"""Wire-level Responses and Anthropic Messages adapter coverage."""

from base64 import b64encode
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any, cast

import msgspec
import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, ProviderHttpError
from vertebra.agent import Agent, AgentRuntime, Tool, TurnRequest
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import ToolCall, ToolResult
from vertebra.agent.providers.anthropic import AnthropicProvider
from vertebra.agent.providers.responses import AzureOpenAIProvider, OpenAIProvider
from vertebra.agent.providers.types import BinaryPart, FileUriPart, ModelCapabilities, ServiceTier, TextPart
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions, RetryPolicy
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes


def _sse(events: list[dict[str, Any]]) -> WireResponse:
    wire = b"".join(
        b"event: " + item["type"].encode() + b"\r\ndata: " + encode_json_bytes(item) + b"\r\n\r\n" for item in events
    )
    return WireResponse(
        headers=(("content-type", "text/event-stream"),),
        chunks=tuple(wire[offset : offset + 13] for offset in range(0, len(wire), 13)),
    )


class _Served(msgspec.Struct, gc=False):
    server: WireServer
    url: str
    client: AsyncHttpClient


@asynccontextmanager
async def _served(
    handle: Callable[[WireRequest], WireResponse], client: AsyncHttpClient | None = None
) -> AsyncGenerator[_Served]:
    async with WireServer(handle) as server:
        yield _Served(server=server, url=server.url, client=client or AsyncHttpClient(trust_env=False))


async def _fresh_payload(
    make_provider: Callable[[AsyncHttpClient, str], Any],
    served: _Served,
    transcript: Sequence[AgentMessage],
    events: list[dict[str, Any]],
) -> dict[str, Any]:
    """Return the request a new provider instance sends for a transcript."""
    bodies: list[dict[str, Any]] = []
    previous = served.server.handler

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        return _sse(events)

    served.server.handler = handle
    try:
        async for _ in make_provider(served.client, served.url).stream_chat(transcript, (), ""):
            pass
    finally:
        served.server.handler = previous
    return bodies[0]


def _step_transcripts(messages: Sequence[AgentMessage], prior: int = 0) -> list[Sequence[AgentMessage]]:
    """Return the transcript each model step of a turn received, given the prior history length."""
    return [messages[:index] for index in range(prior, len(messages)) if messages[index].role == "assistant"]


@pytest.mark.parametrize("auth", ["openai", "azure_key", "azure_token"])
async def test_responses_replays_reasoning_and_native_tool_output(auth: str) -> None:
    """Both Responses endpoints replay encrypted reasoning and correlate tool outputs."""
    from vertebra.agent.providers.responses import AzureOpenAIProvider, OpenAIProvider

    azure = auth != "openai"
    model = "deployment" if azure else "model"
    resolved = "resolved-model"
    reasoning = {"type": "reasoning", "id": "rs_one", "encrypted_content": "opaque", "summary": []}
    call = {
        "type": "function_call",
        "id": "fc_one",
        "call_id": "call_one",
        "name": "lookup",
        "arguments": '{"key":"x"}',
    }
    output = {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Found."}]}
    requests: list[dict[str, Any]] = []

    def handle(request: WireRequest) -> WireResponse:
        assert request.target == ("/openai/v1/responses" if azure else "/v1/responses")
        if auth == "azure_key":
            assert request.header("api-key") == "fixture-token"
            assert request.header("authorization") is None
        else:
            assert request.header("authorization") == "Bearer fixture-token"
        payload = decode_json(request.body)
        requests.append(payload)
        assert payload["model"] == model
        first = len(requests) == 1
        text_events = (
            [{"type": "response.output_item.done", "output_index": 0, "item": reasoning}]
            if first
            else [{"type": "response.output_text.delta", "delta": "Found"}]
        )
        return _sse(
            [
                *text_events,
                {
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "model": resolved,
                        "output": [{key: value for key, value in reasoning.items() if key != "encrypted_content"}, call]
                        if first
                        else [output],
                        "usage": {
                            "input_tokens": 20,
                            "output_tokens": 11,
                            "input_tokens_details": {"cached_tokens": 4},
                            "output_tokens_details": {"reasoning_tokens": 3},
                        },
                    },
                },
            ],
        )

    def lookup(key: str) -> dict[str, str]:
        return {"id": key}

    async def access_token() -> str:
        return "fixture-token"

    async with _served(handle) as served:
        provider: OpenAIProvider
        if azure:
            provider = AzureOpenAIProvider(
                model,
                endpoint=served.url,
                api_key="fixture-token" if auth == "azure_key" else None,
                token_provider=access_token if auth == "azure_token" else None,
                reasoning={"effort": "high"},
                client=served.client,
            )
        else:
            provider = OpenAIProvider(
                model,
                api_key="fixture-token",
                base_url=f"{served.url}/v1",
                reasoning={"effort": "high"},
                client=served.client,
            )
        agent = Agent(name="lookup", system_instruction="Use the catalog.", tools=(Tool(lookup),))
        runtime = AgentRuntime(agent=agent, model_provider=provider)
        result = await runtime.run_turn(TurnRequest(message="Lookup x"))
        await provider.aclose()
        assert not served.client.closed

    assert result.status == "completed"
    assert result.text == "Found."
    assert result.usage == GenAiUsage(input_tokens=40, output_tokens=16, thought_tokens=6, cached_input_tokens=8)
    assert [item.output for item in result.tool_results] == [{"id": "x"}]
    first, second = requests
    assert first["store"] is False
    assert first["stream"] is True
    assert first["include"] == ["reasoning.encrypted_content"]
    assert first["reasoning"] == {"effort": "high"}
    assert first["instructions"] == "Use the catalog."
    assert first["tools"][0]["type"] == "function"
    assert first["tools"][0]["name"] == "lookup"
    assert second["input"][1:3] == [reasoning, call]
    assert second["input"][3] == {
        "type": "function_call_output",
        "call_id": "call_one",
        "output": encode_json({"id": "x"}),
    }
    assert [sample.response_model for sample in runtime.telemetry.genai_recorder.samples] == [resolved, resolved]


async def test_responses_failure_does_not_dispatch_completed_wire_item() -> None:
    """A completed function item cannot execute if the overall response is incomplete."""
    from vertebra.agent.providers.responses import OpenAIProvider

    executed = False

    def lookup() -> str:
        nonlocal executed
        executed = True
        return "unexpected"

    def handle(_request: WireRequest) -> WireResponse:
        call = {"type": "function_call", "call_id": "call_one", "name": "lookup", "arguments": "{}"}
        return _sse(
            [
                {"type": "response.output_item.done", "output_index": 0, "item": call},
                {"type": "response.incomplete", "response": {"status": "incomplete", "output": [call]}},
            ],
        )

    async with _served(handle) as served:
        provider = OpenAIProvider("model", api_key="fixture-token", base_url=served.url, client=served.client)
        result = await AgentRuntime(
            agent=Agent(name="lookup", tools=(Tool(lookup),)), model_provider=provider
        ).run_turn(TurnRequest(message="Lookup x"))

    assert result.status == "error"
    assert result.usage is None
    assert not executed


async def test_anthropic_keeps_signed_blocks_and_replays_tool_errors() -> None:
    """Messages groups tool outputs and retains provider-signed reasoning blocks verbatim."""
    from vertebra.agent.providers.anthropic import AnthropicProvider

    requests: list[dict[str, Any]] = []
    content: list[dict[str, Any]] = [
        {"type": "thinking", "thinking": "Check catalog", "signature": "opaque"},
        {"type": "redacted_thinking", "data": "redacted"},
        {"type": "tool_use", "id": "tool_one", "name": "lookup", "input": {"key": "x"}},
        {"type": "tool_use", "id": "tool_two", "name": "lookup", "input": {"key": "y"}},
    ]

    def handle(request: WireRequest) -> WireResponse:
        assert request.target == "/v1/messages"
        assert request.header("x-api-key") == "fixture-token"
        assert request.header("anthropic-version") == "2023-06-01"
        requests.append(decode_json(request.body))
        usage = {"input_tokens": 6, "cache_read_input_tokens": 4, "cache_creation_input_tokens": 2}
        events: list[dict[str, Any]] = [{"type": "message_start", "message": {"model": "resolved", "usage": usage}}]
        if len(requests) == 1:
            events.extend(
                [
                    {
                        "type": "content_block_start",
                        "index": 0,
                        "content_block": {"type": "thinking", "thinking": "", "signature": ""},
                    },
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "thinking_delta", "thinking": "Check catalog"},
                    },
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "signature_delta", "signature": "opaque"},
                    },
                    {"type": "content_block_stop", "index": 0},
                    {"type": "content_block_start", "index": 1, "content_block": content[1]},
                    {"type": "content_block_stop", "index": 1},
                ]
            )
            for index, block in enumerate(content[2:], start=2):
                events.extend(
                    [
                        {"type": "content_block_start", "index": index, "content_block": {**block, "input": {}}},
                        {
                            "type": "content_block_delta",
                            "index": index,
                            "delta": {"type": "input_json_delta", "partial_json": '{"key":'},
                        },
                        {
                            "type": "content_block_delta",
                            "index": index,
                            "delta": {
                                "type": "input_json_delta",
                                "partial_json": encode_json(block["input"]["key"]) + "}",
                            },
                        },
                        {"type": "content_block_stop", "index": index},
                    ]
                )
            stop_reason = "tool_use"
        else:
            events.extend(
                [
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "Only x found."},
                    },
                    {"type": "content_block_stop", "index": 0},
                ]
            )
            stop_reason = "end_turn"
        events.extend(
            [
                {"type": "message_delta", "delta": {}, "usage": {"output_tokens": 4}},
                {"type": "message_delta", "delta": {"stop_reason": stop_reason}, "usage": {"output_tokens": 8}},
                {"type": "message_stop"},
            ]
        )
        return _sse(events)

    def lookup(key: str) -> dict[str, str]:
        if key == "y":
            raise ValueError("Missing")
        return {"id": key}

    async with _served(handle) as served:
        provider = AnthropicProvider(
            "model",
            api_key="fixture-token",
            max_tokens=100,
            thinking={"type": "adaptive"},
            output_config={"effort": "high"},
            base_url=f"{served.url}/v1",
            client=served.client,
        )
        runtime = AgentRuntime(agent=Agent(name="lookup", tools=(Tool(lookup),)), model_provider=provider)
        result = await runtime.run_turn(TurnRequest(message="Lookup x and y"))

    assert result.status == "completed"
    assert result.text == "Only x found."
    assert result.usage == GenAiUsage(
        input_tokens=24, output_tokens=16, cached_input_tokens=8, cache_write_input_tokens=4
    )
    assert requests[0]["max_tokens"] == 100
    assert requests[0]["thinking"] == {"type": "adaptive"}
    assert requests[0]["output_config"] == {"effort": "high"}
    assert requests[0]["tools"][0]["name"] == "lookup"
    assert requests[1]["messages"][1] == {"role": "assistant", "content": content}
    assert requests[1]["messages"][2] == {
        "role": "user",
        "content": [
            {"type": "tool_result", "tool_use_id": "tool_one", "content": encode_json({"id": "x"})},
            {"type": "tool_result", "tool_use_id": "tool_two", "content": "Tool execution failed", "is_error": True},
        ],
    }


async def test_anthropic_joins_fragmented_blocks_once() -> None:
    """Fragmented text, thinking, and signature deltas replay as fully joined blocks."""
    from vertebra.agent.providers.anthropic import AnthropicProvider

    requests: list[dict[str, Any]] = []
    letters = [chr(ord("a") + offset % 26) for offset in range(500)]
    thoughts = ["Check ", "", "the ", "catalog"]
    signatures = ["opa", "que-", "", "signature"]
    content: list[dict[str, Any]] = [
        {"type": "thinking", "thinking": "".join(thoughts), "signature": "".join(signatures)},
        {"type": "text", "text": "He" + "".join(letters)},
        {"type": "tool_use", "id": "tool_one", "name": "lookup", "input": {"key": "x"}},
    ]

    def deltas(index: int, delta_type: str, field: str, values: list[str]) -> list[dict[str, Any]]:
        return [
            {"type": "content_block_delta", "index": index, "delta": {"type": delta_type, field: value}}
            for value in values
        ]

    def handle(request: WireRequest) -> WireResponse:
        requests.append(decode_json(request.body))
        events: list[dict[str, Any]] = [{"type": "message_start", "message": {"model": "resolved"}}]
        if len(requests) == 1:
            events.append(
                {
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": {"type": "thinking", "thinking": "", "signature": ""},
                }
            )
            events.extend(deltas(0, "thinking_delta", "thinking", thoughts))
            events.extend(deltas(0, "signature_delta", "signature", signatures))
            events.append({"type": "content_block_stop", "index": 0})
            events.append({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": "He"}})
            events.extend(deltas(1, "text_delta", "text", letters))
            events.append({"type": "content_block_stop", "index": 1})
            events.append(
                {"type": "content_block_start", "index": 2, "content_block": {**content[2], "input": {}}},
            )
            events.extend(deltas(2, "input_json_delta", "partial_json", ['{"key":', '"x"}']))
            events.append({"type": "content_block_stop", "index": 2})
            stop_reason = "tool_use"
        else:
            events.extend(
                [
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
                    *deltas(0, "text_delta", "text", ["", "Found ", "x."]),
                    {"type": "content_block_stop", "index": 0},
                ]
            )
            stop_reason = "end_turn"
        events.extend([{"type": "message_delta", "delta": {"stop_reason": stop_reason}}, {"type": "message_stop"}])
        return _sse(events)

    def lookup(key: str) -> dict[str, str]:
        return {"id": key}

    async with _served(handle) as served:
        provider = AnthropicProvider("model", api_key="fixture-token", base_url=served.url, client=served.client)
        runtime = AgentRuntime(agent=Agent(name="lookup", tools=(Tool(lookup),)), model_provider=provider)
        frames = [frame async for frame in runtime.stream_turn(TurnRequest(message="Lookup x"))]

    assert frames[-1].event_type == "done"
    assert (
        "".join(frame.text or "" for frame in frames if frame.event_type == "delta") == content[1]["text"] + "Found x."
    )
    assert "".join(frame.text or "" for frame in frames if frame.event_type == "thought") == content[0]["thinking"]
    assert len(requests) == 2
    assert requests[1]["messages"][1] == {"role": "assistant", "content": content}
    assert encode_json(requests[1]["messages"][1]["content"]) == encode_json(content)


@pytest.mark.parametrize("provider_name", ["openai", "azure", "anthropic"])
async def test_custom_endpoint_uses_injected_auth_instead_of_environment_keys(
    provider_name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The configured credential for a public service stays off a proxy request."""
    from vertebra.agent.providers.anthropic import AnthropicProvider
    from vertebra.agent.providers.responses import AzureOpenAIProvider, OpenAIProvider
    from vertebra.agent.runtime import ModelProvider

    monkeypatch.setenv("OPENAI_API_KEY", "main-openai-key")
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "main-azure-key")
    monkeypatch.setenv("AZURE_OPENAI_ENDPOINT", "https://main.openai.azure.com")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "main-anthropic-key")
    requests: list[str] = []

    def handle(request: WireRequest) -> WireResponse:
        requests.append(request.target)
        assert request.header("authorization") == "Bearer proxy-token"
        assert request.header("api-key") is None and request.header("x-api-key") is None
        if provider_name == "anthropic":
            return _sse([{"type": "message_delta", "delta": {"stop_reason": "end_turn"}}, {"type": "message_stop"}])
        return _sse([{"type": "response.completed", "response": {"status": "completed", "output": []}}])

    proxy_client = AsyncHttpClient(trust_env=False, default_headers={"Authorization": "Bearer proxy-token"})
    async with _served(handle, proxy_client) as served:
        client = served.client
        provider: ModelProvider
        match provider_name:
            case "openai":
                provider = OpenAIProvider("model", base_url=f"{served.url}/v1", client=client)
            case "azure":
                provider = AzureOpenAIProvider("model", endpoint=served.url, client=client)
            case _:
                provider = AnthropicProvider("model", base_url=f"{served.url}/v1", client=client)
        result = await AgentRuntime(model_provider=provider).run_turn(TurnRequest(message="Hello"))

    assert result.status == "completed"
    assert len(requests) == 1


@pytest.mark.parametrize("has_visible_output", [False, True])
async def test_anthropic_overload_retries_only_before_visible_output(has_visible_output: bool) -> None:
    """A provider-sent overload gets the same bounded retry as HTTP 529."""
    from vertebra.agent.providers.anthropic import AnthropicProvider

    attempts = 0

    def handle(_request: WireRequest) -> WireResponse:
        nonlocal attempts
        attempts += 1
        events: list[dict[str, Any]] = [{"type": "message_start", "message": {"model": "resolved"}}]
        if attempts > 1 or has_visible_output:
            events.extend(
                [
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "Ready"}},
                    {"type": "content_block_stop", "index": 0},
                ]
            )
        if attempts == 1:
            events.append({"type": "error", "error": {"type": "overloaded_error", "message": "internal detail"}})
        else:
            events.extend([{"type": "message_delta", "delta": {"stop_reason": "end_turn"}}, {"type": "message_stop"}])
        return _sse(events)

    async with _served(handle) as served:
        runtime = AgentRuntime(
            model_provider=AnthropicProvider(
                "model", api_key="fixture-token", base_url=served.url, client=served.client
            ),
            retry_policy=RetryPolicy(base_delay_seconds=0),
        )
        result = await runtime.run_turn(TurnRequest(message="Lookup x"))

    assert result.status == ("error" if has_visible_output else "completed")
    assert attempts == (1 if has_visible_output else 2)
    assert result.text == "Ready"


async def test_responses_turn_close_closes_http_stream() -> None:
    """The wire is closed when a caller abandons a partial turn."""
    from vertebra.agent.providers.responses import OpenAIProvider

    start = b'data: {"type":"response.output_text.delta","delta":"start"}\n\n'
    async with _served(lambda _: WireResponse(chunks=(start,), hold_open=True)) as served:
        runtime = AgentRuntime(
            model_provider=OpenAIProvider("model", api_key="fixture-token", base_url=served.url, client=served.client)
        )
        stream = runtime.stream_turn(TurnRequest(message="Lookup x"))
        assert (await anext(stream)).text == "start"
        await stream.aclose()
        await served.server.wait_disconnect(1.0)


async def test_anthropic_history_reuse_keeps_merged_content_stable() -> None:
    """Reused fragments send the history a new provider builds and never grow a merged tool round."""
    from vertebra.agent.providers.anthropic import AnthropicProvider

    requests: list[dict[str, Any]] = []
    rounds = [[("tool_one", "x"), ("tool_two", "y")], [("tool_three", "z")]]
    thinking = {"type": "thinking", "thinking": "Check catalog", "signature": "opaque"}
    stop: list[dict[str, Any]] = [
        {"type": "message_delta", "delta": {"stop_reason": "end_turn"}},
        {"type": "message_stop"},
    ]

    def make_provider(client: AsyncHttpClient, base_url: str) -> AnthropicProvider:
        return AnthropicProvider(
            "model", api_key="fixture-token", base_url=base_url, client=client, replay_scope="fixture"
        )

    def handle(request: WireRequest) -> WireResponse:
        requests.append(decode_json(request.body))
        events: list[dict[str, Any]] = [{"type": "message_start", "message": {"model": "resolved"}}]
        if len(requests) > len(rounds):
            events.extend(
                [
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "Done."}},
                    {"type": "content_block_stop", "index": 0},
                    *stop,
                ]
            )
            return _sse(events)
        events.extend(
            [
                {"type": "content_block_start", "index": 0, "content_block": thinking},
                {"type": "content_block_stop", "index": 0},
            ]
        )
        for index, (call_id, key) in enumerate(rounds[len(requests) - 1], start=1):
            block = {"type": "tool_use", "id": call_id, "name": "lookup", "input": {}}
            arguments = {"type": "input_json_delta", "partial_json": encode_json({"key": key})}
            events.extend(
                [
                    {"type": "content_block_start", "index": index, "content_block": block},
                    {"type": "content_block_delta", "index": index, "delta": arguments},
                    {"type": "content_block_stop", "index": index},
                ]
            )
        events.extend([{"type": "message_delta", "delta": {"stop_reason": "tool_use"}}, {"type": "message_stop"}])
        return _sse(events)

    def lookup(key: str) -> dict[str, str]:
        return {"id": key}

    async with _served(handle) as served:
        runtime = AgentRuntime(
            agent=Agent(name="lookup", tools=(Tool(lookup),)), model_provider=make_provider(served.client, served.url)
        )
        response = await runtime.run_turn(TurnRequest(message="Lookup x, y, then z"))
        transcripts = _step_transcripts(response.messages)
        fresh = [await _fresh_payload(make_provider, served, transcript, stop) for transcript in transcripts]

    assert response.status == "completed"
    assert response.text == "Done."
    assert len(requests) == len(transcripts) == 3
    for request, payload in zip(requests, fresh, strict=True):
        assert request["messages"] == payload["messages"]
    second, third = requests[1]["messages"], requests[2]["messages"]
    assert third[: len(second)] == second
    assert [message["role"] for message in third] == ["user", "assistant", "user", "assistant", "user"]
    assert third[1]["content"][0] == third[3]["content"][0] == thinking
    assert [block["tool_use_id"] for block in third[2]["content"]] == ["tool_one", "tool_two"]
    assert [block["tool_use_id"] for block in third[4]["content"]] == ["tool_three"]


async def test_responses_history_encodes_each_tool_output_once_per_turn(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unchanged tool outputs and call arguments are serialized on their first step only."""
    from vertebra.agent.providers.responses import OpenAIProvider

    requests: list[dict[str, Any]] = []
    encoded: list[Any] = []
    rows = [{"id": row, "text": "x" * 100} for row in range(137)]
    history = (
        AgentMessage(role="user", content="Look up A-0"),
        AgentMessage(role="assistant", tool_calls=(ToolCall(id="call_0", name="lookup", arguments={"order": "A-0"}),)),
        AgentMessage(
            role="tool",
            tool_call_id="call_0",
            tool_result=ToolResult(call_id="call_0", name="lookup", output={"order": "A-0", "rows": rows}),
        ),
    )
    text = {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Done."}]}
    stop = [{"type": "response.completed", "response": {"status": "completed", "output": [text]}}]

    def counting_encode(value: Any) -> str:
        encoded.append(value)
        return encode_json(value)

    def make_provider(client: AsyncHttpClient, base_url: str) -> OpenAIProvider:
        return OpenAIProvider(
            "model", api_key="fixture-token", base_url=base_url, client=client, replay_scope="fixture"
        )

    def lookup(order: str) -> dict[str, Any]:
        return {"order": order, "rows": rows}

    def handle(request: WireRequest) -> WireResponse:
        requests.append(decode_json(request.body))
        step = len(requests)
        if step == 3:
            return _sse(stop)
        call = {
            "type": "function_call",
            "id": f"fc_{step}",
            "call_id": f"call_{step}",
            "name": "lookup",
            "arguments": encode_json({"order": f"A-{step}"}),
        }
        return _sse([{"type": "response.completed", "response": {"status": "completed", "output": [call]}}])

    monkeypatch.setattr("vertebra.agent.providers.responses.encode_json", counting_encode)
    async with _served(handle) as served:
        runtime = AgentRuntime(
            agent=Agent(name="lookup", tools=(Tool(lookup),)), model_provider=make_provider(served.client, served.url)
        )
        response = await runtime.run_turn(TurnRequest(prompt="Then A-1 and A-2", messages=history))
        turn_encoded = list(encoded)
        transcripts = _step_transcripts(response.messages, len(history))
        fresh = [await _fresh_payload(make_provider, served, transcript, stop) for transcript in transcripts]

    assert response.status == "completed"
    assert [len(request["input"]) for request in requests] == [4, 6, 8]
    assert sorted(value["order"] for value in turn_encoded if "rows" in value) == ["A-0", "A-1", "A-2"]
    assert [value for value in turn_encoded if "rows" not in value] == [{"order": "A-0"}]
    outputs = [item for item in requests[2]["input"] if item.get("type") == "function_call_output"]
    assert [decode_json(item["output"])["order"] for item in outputs] == ["A-0", "A-1", "A-2"]
    assert len(transcripts) == 3
    for request, payload in zip(requests, fresh, strict=True):
        assert request["input"] == payload["input"]


@pytest.mark.parametrize(
    ("defaults", "request_options", "expected_present", "expected_absent"),
    [
        (
            {},
            None,
            {"max_tokens": 4096},
            ("temperature", "top_p", "top_k", "stop_sequences"),
        ),
        (
            {
                "max_tokens": 512,
                "temperature": 0.0,
                "top_p": 0.85,
                "top_k": 32,
                "stop_sequences": ("END",),
            },
            None,
            {
                "max_tokens": 512,
                "temperature": 0.0,
                "top_p": 0.85,
                "top_k": 32,
                "stop_sequences": ["END"],
            },
            (),
        ),
        (
            {
                "max_tokens": 512,
                "temperature": 0.7,
                "top_p": 0.9,
                "top_k": 40,
                "stop_sequences": ("END",),
            },
            GenerationOptions(temperature=0.0, max_tokens=256, stop_sequences=("HALT", "STOP")),
            {
                "max_tokens": 256,
                "temperature": 0.0,
                "top_p": 0.9,
                "top_k": 40,
                "stop_sequences": ["HALT", "STOP"],
            },
            (),
        ),
    ],
    ids=["unset", "defaults-only", "per-request-overlay"],
)
async def test_anthropic_forwards_generation_defaults_and_overrides(
    defaults: dict[str, Any],
    request_options: GenerationOptions | None,
    expected_present: dict[str, Any],
    expected_absent: tuple[str, ...],
) -> None:
    """AnthropicProvider emits constructor defaults and overlays TurnRequest.generation_options."""
    requests: list[dict[str, Any]] = []

    def handle(request: WireRequest) -> WireResponse:
        requests.append(decode_json(request.body))
        return _sse(
            [
                {"type": "message_start", "message": {"model": "resolved"}},
                {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "ok"}},
                {"type": "content_block_stop", "index": 0},
                {"type": "message_delta", "delta": {"stop_reason": "end_turn"}},
                {"type": "message_stop"},
            ]
        )

    async with _served(handle) as served:
        provider = AnthropicProvider(
            "model",
            api_key="test-token-placeholder",
            base_url=f"{served.url}/v1",
            client=served.client,
            **defaults,
        )
        runtime = AgentRuntime(model_provider=provider)
        result = await runtime.run_turn(TurnRequest(message="Hello", generation_options=request_options))

    assert result.status == "completed"
    assert len(requests) == 1
    payload = requests[0]
    for key, value in expected_present.items():
        assert payload[key] == value
    for key in expected_absent:
        assert key not in payload


@pytest.mark.parametrize("provider_kind", ["openai", "azure"])
@pytest.mark.parametrize(
    ("defaults", "request_options", "expected_present", "expected_absent"),
    [
        (
            {},
            None,
            {},
            ("max_output_tokens", "max_tokens", "temperature", "top_p", "top_k", "stop_sequences", "stop"),
        ),
        (
            {"max_output_tokens": 512, "temperature": 0.0, "top_p": 0.9},
            None,
            {"max_output_tokens": 512, "temperature": 0.0, "top_p": 0.9},
            ("max_tokens", "top_k", "stop_sequences", "stop"),
        ),
        (
            {"max_output_tokens": 512, "temperature": 0.7, "top_p": 0.9},
            GenerationOptions(
                max_tokens=200,
                temperature=0.0,
                top_k=50,
                stop_sequences=("END",),
            ),
            {"max_output_tokens": 200, "temperature": 0.0, "top_p": 0.9},
            ("max_tokens", "top_k", "stop_sequences", "stop"),
        ),
    ],
    ids=["unset", "defaults-only", "per-request-overlay-ignores-unsupported"],
)
async def test_responses_forwards_generation_defaults_and_overrides(
    provider_kind: str,
    defaults: dict[str, Any],
    request_options: GenerationOptions | None,
    expected_present: dict[str, Any],
    expected_absent: tuple[str, ...],
) -> None:
    """OpenAIProvider and AzureOpenAIProvider forward supported defaults and GenerationOptions overrides."""
    requests: list[dict[str, Any]] = []

    def handle(request: WireRequest) -> WireResponse:
        requests.append(decode_json(request.body))
        return _sse([{"type": "response.completed", "response": {"status": "completed", "output": []}}])

    async with _served(handle) as served:
        provider: OpenAIProvider
        if provider_kind == "azure":
            provider = AzureOpenAIProvider(
                "deployment",
                endpoint=served.url,
                api_key="test-token-placeholder",
                client=served.client,
                **defaults,
            )
        else:
            provider = OpenAIProvider(
                "model",
                api_key="test-token-placeholder",
                base_url=f"{served.url}/v1",
                client=served.client,
                **defaults,
            )
        runtime = AgentRuntime(model_provider=provider)
        result = await runtime.run_turn(TurnRequest(message="Hello", generation_options=request_options))

    assert result.status == "completed"
    assert len(requests) == 1
    payload = requests[0]
    for key, value in expected_present.items():
        assert payload[key] == value
    for key in expected_absent:
        assert key not in payload


@pytest.mark.parametrize(
    ("provider_kind", "kwargs"),
    [
        ("anthropic", {"max_tokens": 0}),
        ("anthropic", {"max_tokens": True}),
        ("anthropic", {"temperature": -0.1}),
        ("anthropic", {"top_p": 0.0}),
        ("anthropic", {"top_k": 0}),
        ("anthropic", {"stop_sequences": ("",)}),
        ("openai", {"max_output_tokens": 0}),
        ("openai", {"max_output_tokens": True}),
        ("openai", {"temperature": float("nan")}),
        ("openai", {"top_p": 1.5}),
        ("azure", {"max_output_tokens": -1}),
        ("azure", {"temperature": -0.5}),
        ("azure", {"top_p": 0.0}),
    ],
)
def test_provider_generation_defaults_reject_invalid_values(provider_kind: str, kwargs: dict[str, Any]) -> None:
    """Provider constructors reject invalid generation defaults."""
    with pytest.raises(ValueError):
        if provider_kind == "anthropic":
            AnthropicProvider("model", api_key="test-token-placeholder", **kwargs)
        elif provider_kind == "azure":
            AzureOpenAIProvider(
                "deployment",
                endpoint="https://example.openai.azure.com",
                api_key="test-token-placeholder",
                **kwargs,
            )
        else:
            OpenAIProvider("model", api_key="test-token-placeholder", **kwargs)


@pytest.mark.parametrize("provider_kind", ["anthropic", "openai"])
async def test_provider_rejects_non_generation_options_context_metadata(provider_kind: str) -> None:
    """Providers fail loudly when agent.generation_options metadata is not a GenerationOptions."""

    def handle(_request: WireRequest) -> WireResponse:
        return _sse([{"type": "response.completed", "response": {"status": "completed", "output": []}}])

    async with _served(handle) as served:
        provider: AnthropicProvider | OpenAIProvider = (
            AnthropicProvider(
                "model", api_key="test-token-placeholder", base_url=f"{served.url}/v1", client=served.client
            )
            if provider_kind == "anthropic"
            else OpenAIProvider(
                "model", api_key="test-token-placeholder", base_url=f"{served.url}/v1", client=served.client
            )
        )
        context = AgentContext(metadata={GENERATION_OPTIONS_CONTEXT_KEY: {"temperature": 0.5}})
        with pytest.raises(TypeError):
            async for _ in provider.stream_chat([], (), "", context=context):
                pass


class _ParitySchema(msgspec.Struct):
    """Structured schema target for Anthropic and Responses parity checks."""

    summary: str
    count: int


def _make_parity_provider(
    provider_kind: str,
    base_url: str,
    client: AsyncHttpClient | None,
) -> AnthropicProvider | OpenAIProvider:
    if provider_kind == "anthropic":
        return AnthropicProvider(
            "claude-test",
            api_key="test-token-placeholder",
            base_url=f"{base_url}/v1",
            output_config={"effort": "high"},
            client=client,
        )
    if provider_kind == "azure":
        return AzureOpenAIProvider(
            "azure-deployment",
            endpoint=base_url,
            api_key="test-token-placeholder",
            client=client,
        )
    return OpenAIProvider(
        "gpt-test",
        api_key="test-token-placeholder",
        base_url=f"{base_url}/v1",
        client=client,
    )


@pytest.mark.parametrize(
    ("provider_kind", "tier", "expected_wire_tier", "tool_choice"),
    [
        ("anthropic", "standard", "standard_only", "required"),
        ("anthropic", "priority", "auto", "lookup"),
        ("openai", "standard", "default", "none"),
        ("openai", "flex", "flex", "lookup"),
        ("azure", "priority", "priority", "auto"),
    ],
)
async def test_anthropic_and_responses_options_service_tier_multimodal_and_529(
    provider_kind: str,
    tier: ServiceTier,
    expected_wire_tier: str,
    tool_choice: str,
) -> None:
    """Verify capabilities, output_schema, ServiceTier, prompt caching, multimodal parts, HTTP 529, and aclose."""
    requests: list[dict[str, Any]] = []
    return_529 = False
    raw_image = b"\x89PNG\r\n"
    raw_pdf = b"%PDF-1.7"
    image_b64 = b64encode(raw_image).decode("ascii")
    pdf_b64 = b64encode(raw_pdf).decode("ascii")
    schema = GenerationOptions.schema_from(_ParitySchema)

    def lookup(key: str) -> str:
        return key

    def handle(request: WireRequest) -> WireResponse:
        if return_529:
            return WireResponse(status=529, chunks=(b"overloaded upstream",))
        requests.append(decode_json(request.body))
        if provider_kind == "anthropic":
            return _sse(
                [
                    {"type": "message_start", "message": {"model": "claude-test"}},
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "Ok"}},
                    {"type": "content_block_stop", "index": 0},
                    {"type": "message_delta", "delta": {"stop_reason": "end_turn"}},
                    {"type": "message_stop"},
                ]
            )
        return _sse([{"type": "response.completed", "response": {"status": "completed", "output": []}}])

    multimodal_user = AgentMessage(
        role="user",
        content=(
            TextPart(text="Describe:", cache_control="ephemeral"),
            BinaryPart(data=raw_image, mime_type="image/png"),
            BinaryPart(data=raw_pdf, mime_type="application/pdf", filename="guide.pdf"),
            FileUriPart(uri="https://example.invalid/photo.jpg", mime_type="image/jpeg"),
            FileUriPart(uri="https://example.invalid/report.pdf", mime_type="application/pdf", filename="report.pdf"),
        ),
    )
    plain_assistant = AgentMessage(role="assistant", content="Noted.")
    multimodal_assistant = AgentMessage(role="assistant", content=(TextPart(text="Working."),))

    async with _served(handle) as served:
        provider = _make_parity_provider(provider_kind, served.url, served.client)
        expected_tiers: tuple[ServiceTier, ...] = (
            ("standard", "priority") if provider_kind == "anthropic" else ("standard", "flex", "priority")
        )
        assert provider.capabilities == ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=True,
            supports_thinking=True,
            supports_prompt_caching=True,
            supported_service_tiers=expected_tiers,
        )

        options = GenerationOptions(
            temperature=0.0,
            max_tokens=128,
            top_p=0.5,
            top_k=16,
            stop_sequences=("STOP",),
            output_schema=schema,
            prompt_cache_key="cache-key-1",
            tool_choice=tool_choice,
        )
        _ = [
            event
            async for event in provider.stream_chat(
                (multimodal_user, plain_assistant, multimodal_assistant),
                (Tool(lookup),),
                "System guidance.",
                generation_options=options,
                service_tier=tier,
            )
        ]

        return_529 = True
        with pytest.raises(ProviderHttpError) as http_error:
            _ = [event async for event in provider.stream_chat((AgentMessage(role="user", content="Retry?"),), (), "")]
        assert http_error.value.status_code == 529

        await provider.aclose()
        assert not served.client.closed

        owned = _make_parity_provider(provider_kind, served.url, None)
        owned._transport.open(
            served.url,
            headers={},
            payload={},
            dialect="anthropic" if provider_kind == "anthropic" else "responses",
        ).close()
        owned_client = owned._transport._client
        assert owned_client is not None
        await owned.aclose()
        assert owned_client.closed
        assert owned._transport._client is None

    sent = requests[0]
    assert sent["service_tier"] == expected_wire_tier
    if provider_kind == "anthropic":
        assert sent["system"] == [{"type": "text", "text": "System guidance.", "cache_control": {"type": "ephemeral"}}]
        assert sent["output_config"] == {"effort": "high", "format": {"type": "json_schema", "schema": schema}}
        expected_choice = {"type": "any"} if tool_choice == "required" else {"type": "tool", "name": "lookup"}
        assert sent["tool_choice"] == expected_choice
        assert sent["messages"] == [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Describe:", "cache_control": {"type": "ephemeral"}},
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": image_b64}},
                    {
                        "type": "document",
                        "source": {"type": "base64", "media_type": "application/pdf", "data": pdf_b64},
                    },
                    {"type": "image", "source": {"type": "url", "url": "https://example.invalid/photo.jpg"}},
                    {"type": "document", "source": {"type": "url", "url": "https://example.invalid/report.pdf"}},
                ],
            },
            {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "Noted."},
                    {"type": "text", "text": "Working."},
                ],
            },
        ]
    else:
        assert sent["max_output_tokens"] == 128
        assert sent["temperature"] == 0.0
        assert sent["top_p"] == 0.5
        assert sent["prompt_cache_key"] == "cache-key-1"
        assert sent["text"] == {"format": {"type": "json_schema", "name": "output", "schema": schema}}
        expected_responses_choice: Any = (
            {"type": "function", "name": "lookup"} if tool_choice == "lookup" else tool_choice
        )
        assert sent["tool_choice"] == expected_responses_choice
        assert sent["input"] == [
            {
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "Describe:"},
                    {"type": "input_image", "image_url": f"data:image/png;base64,{image_b64}"},
                    {
                        "type": "input_file",
                        "file_data": f"data:application/pdf;base64,{pdf_b64}",
                        "filename": "guide.pdf",
                    },
                    {"type": "input_image", "image_url": "https://example.invalid/photo.jpg"},
                    {
                        "type": "input_file",
                        "file_url": "https://example.invalid/report.pdf",
                        "filename": "report.pdf",
                    },
                ],
            },
            {"role": "assistant", "content": "Noted."},
            {"role": "assistant", "content": [{"type": "output_text", "text": "Working."}]},
        ]


@pytest.mark.parametrize(
    ("provider_kind", "bad_tier", "bad_mime"),
    [
        ("anthropic", "flex", None),
        ("anthropic", "deferred", None),
        ("anthropic", None, "audio/mpeg"),
        ("openai", "deferred", None),
        ("azure", "deferred", None),
    ],
)
async def test_anthropic_and_responses_reject_unsupported_tiers_and_mimes(
    provider_kind: str,
    bad_tier: ServiceTier | None,
    bad_mime: str | None,
) -> None:
    """Reject unsupported ServiceTier values and unsupported Anthropic BinaryPart MIME types."""
    async with _served(lambda _: _sse([])) as served:
        provider = _make_parity_provider(provider_kind, served.url, served.client)
        messages = (
            (AgentMessage(role="user", content=(BinaryPart(data=b"audio", mime_type=bad_mime),)),)
            if bad_mime is not None
            else (AgentMessage(role="user", content="Hello"),)
        )
        with pytest.raises(ValueError):
            _ = [event async for event in provider.stream_chat(messages, (), "", service_tier=bad_tier)]


async def test_t06_responses_instructions_previous_response_id_limits_and_tool_ids() -> None:
    """Separate Responses instructions from input, scope previous_response_id to one turn, and validate tool IDs."""

    class _FakeSummary:
        usage = (1, 1, 0, 0, None)
        cost_usd = None
        complete = True
        finish_reason = "completed"
        response_model = "gpt-5"
        tool_calls: list[Any] = []
        replay = None
        continuation_token = None

    class _FakeBatch:
        deltas = [("delta", "ok")]
        first = True
        summary = _FakeSummary()

    class _FakeStream:
        async def next_batch(self) -> _FakeBatch:
            return _FakeBatch()

        def close(self) -> None:
            pass

    class _CapturingClient:
        def __init__(self) -> None:
            self.calls: list[dict[str, Any]] = []

        def provider_stream(self, url: str, **kwargs: Any) -> _FakeStream:
            self.calls.append({"url": url, **kwargs})
            return _FakeStream()

        def close(self) -> None:
            pass

    client = _CapturingClient()
    provider = OpenAIProvider(
        "gpt-5",
        api_key="test-key",
        client=cast("AsyncHttpClient", client),
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=3.0,
        max_hops=4,
    )
    messages = (
        AgentMessage(role="system", content="Inline one"),
        AgentMessage(role="user", content="Hello"),
        AgentMessage(role="system", content="Inline two"),
    )
    ctx = AgentContext(metadata={"previous_response_id": "resp-from-ctx"})
    _ = [
        b
        async for b in provider.stream_chat_batches(
            messages, (), "Top instruction", context=ctx, previous_response_id="resp-explicit"
        )
    ]
    body1 = decode_json(client.calls[0]["body"])
    assert body1["instructions"] == "Top instruction\n\nInline one\n\nInline two"
    assert body1["input"] == [{"role": "user", "content": "Hello"}]
    assert body1["previous_response_id"] == "resp-explicit"
    assert body1["store"] is False
    assert client.calls[0]["max_frame_bytes"] == 4096

    _ = [
        event async for event in provider.stream_chat((AgentMessage(role="user", content="Next"),), (), "", context=ctx)
    ]
    body2 = decode_json(client.calls[1]["body"])
    assert body2["previous_response_id"] == "resp-from-ctx"
    assert "instructions" not in body2

    _ = [b async for b in provider.stream_chat_batches((AgentMessage(role="user", content="Fresh"),), (), "")]
    body3 = decode_json(client.calls[2]["body"])
    assert "previous_response_id" not in body3

    with pytest.raises(ValueError, match="previous_response_id"):
        _ = [
            b
            async for b in provider.stream_chat_batches(
                (AgentMessage(role="user", content="Hi"),), (), "", previous_response_id="   "
            )
        ]

    with pytest.raises(ValueError, match="text content"):
        _ = [
            b
            async for b in provider.stream_chat_batches(
                (AgentMessage(role="system", content=(BinaryPart(data=b"x", mime_type="image/png"),)),), (), ""
            )
        ]

    with pytest.raises(ValueError, match="tool_call_id"):
        _ = [
            b
            async for b in provider.stream_chat_batches(
                (AgentMessage(role="tool", tool_call_id="", content="x"),), (), ""
            )
        ]
    assert len(client.calls) == 3

    azure_client = _CapturingClient()
    azure = AzureOpenAIProvider(
        "deploy-1",
        endpoint="https://example.openai.azure.com",
        api_key="az-key",
        client=cast("AsyncHttpClient", azure_client),
        max_frame_bytes=2048,
        max_hops=2,
    )
    _ = [b async for b in azure.stream_chat_batches(messages, (), "Azure top")]
    az_body = decode_json(azure_client.calls[0]["body"])
    assert az_body["instructions"] == "Azure top\n\nInline one\n\nInline two"
    assert az_body["input"] == [{"role": "user", "content": "Hello"}]
    assert azure_client.calls[0]["max_frame_bytes"] == 2048
