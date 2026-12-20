"""Wire tests for Chat Completions and native Ollama model adapters."""

from base64 import b64encode
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from hashlib import sha256
from typing import Any, Literal, cast
from urllib.parse import urlsplit

import msgspec
import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, ProviderHttpError
from vertebra.agent.agents import Agent, AgentMessage, ProviderReplay
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers.anthropic import AnthropicProvider
from vertebra.agent.providers.chat import ChatProfile, OpenAICompatibleProvider, OpenRouterProvider
from vertebra.agent.providers.ollama import OllamaProvider
from vertebra.agent.providers.types import BinaryPart, FileUriPart, ModelCapabilities, ServiceTier, TextPart
from vertebra.agent.runtime import (
    GENERATION_OPTIONS_CONTEXT_KEY,
    AgentRuntime,
    GenerationOptions,
    RetryPolicy,
    TurnRequest,
)
from vertebra.utils.serializers import decode_json, encode_json


def _choice(delta: dict[str, Any], reason: str | None = None, **fields: Any) -> dict[str, Any]:
    return {"choices": [{"index": 0, "delta": delta, "finish_reason": reason}], **fields}


def _sse(*frames: dict[str, Any] | str) -> str:
    return "".join(f"data: {frame if isinstance(frame, str) else encode_json(frame)}\r\n\r\n" for frame in frames)


_ROWS = [{"id": row, "text": "x" * 100} for row in range(137)]
_CHAT_STOP = (_sse(_choice({"content": "Done"}, "stop"), "[DONE]"), "text/event-stream")
_OLLAMA_STOP = (
    encode_json({"message": {"role": "assistant", "content": "Done"}, "done": True, "done_reason": "stop"}) + "\n",
    "application/x-ndjson",
)


def _chat_tool_step(call_id: str, order: str) -> str:
    call = {"index": 0, "id": call_id, "function": {"name": "lookup", "arguments": encode_json({"order": order})}}
    return _sse(_choice({"tool_calls": [call]}, "tool_calls"), "[DONE]")


def _reply(status: int, *, text: str, headers: dict[str, str]) -> WireResponse:
    return WireResponse(status=status, headers=tuple(headers.items()), chunks=(text.encode(),))


class _Served(msgspec.Struct, gc=False):
    server: WireServer
    url: str
    client: AsyncHttpClient


@asynccontextmanager
async def _served(handle: Callable[[WireRequest], WireResponse]) -> AsyncGenerator[_Served]:
    async with WireServer(handle) as server:
        yield _Served(server=server, url=server.url, client=AsyncHttpClient(trust_env=False))


async def _fresh_wire(
    make_provider: Callable[[AsyncHttpClient, str], Any],
    served: _Served,
    transcript: Sequence[AgentMessage],
    reply: tuple[str, str],
) -> list[dict[str, Any]]:
    """Return the wire history a new provider instance sends for a transcript."""
    bodies: list[dict[str, Any]] = []
    previous = served.server.handler

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        return _reply(200, text=reply[0], headers={"Content-Type": reply[1]})

    served.server.handler = handle
    try:
        async for _ in make_provider(served.client, served.url).stream_chat(transcript, (), ""):
            pass
    finally:
        served.server.handler = previous
    messages: list[dict[str, Any]] = bodies[0]["messages"]
    return messages


async def test_openrouter_replays_streamed_reasoning_and_reports_gateway_usage() -> None:
    """Tool follow-ups replay opaque blocks and count an accounting frame exactly once."""
    bodies: list[dict[str, Any]] = []
    invocations: list[str] = []
    reasoning = {"type": "reasoning.encrypted", "data": "opaque", "format": "anthropic-claude-v1", "index": 0}
    summary = {"type": "reasoning.summary", "summary": "private summary", "index": 1}

    def lookup(order: str) -> dict[str, str]:
        invocations.append(order)
        return {"order": order, "state": "shipped"}

    def handle(request: WireRequest) -> WireResponse:
        assert request.target == "/api/v1/chat/completions"
        assert request.header("authorization") == "Bearer fixture-key"
        body = decode_json(request.body)
        bodies.append(body)
        assert body["provider"] == {"only": ["anthropic"], "allow_fallbacks": False, "require_parameters": True}
        assert body["tools"][0]["function"]["name"] == "lookup"
        if len(bodies) == 1:
            frames = _sse(
                _choice({"reasoning_details": [reasoning]}, model="anthropic/claude", provider="Anthropic"),
                _choice(
                    {
                        "reasoning_details": [summary],
                        "tool_calls": [
                            {"index": 0, "id": "call_1", "function": {"name": "lookup", "arguments": '{ "order": '}}
                        ],
                    }
                ),
                _choice({"tool_calls": [{"index": 0, "function": {"arguments": '"A-1" }'}}]}, "tool_calls"),
                _choice(
                    {"content": ""},
                    "tool_calls",
                    usage={
                        "prompt_tokens": 20,
                        "completion_tokens": 8,
                        "cost": 0.1,
                        "completion_tokens_details": {"reasoning_tokens": 3},
                    },
                ),
                "[DONE]",
            )
        else:
            assistant, result = body["messages"][-2:]
            assert assistant["reasoning_details"] == [reasoning, summary]
            assert assistant["tool_calls"][0]["id"] == "call_1"
            assert assistant["tool_calls"][0]["function"]["arguments"] == '{ "order": "A-1" }'
            assert result["tool_call_id"] == "call_1"
            assert decode_json(result["content"]) == {"order": "A-1", "state": "shipped"}
            frames = _sse(
                _choice({"content": "Shipped."}, "stop", model="anthropic/claude"),
                _choice({}, "stop", usage={"prompt_tokens": 30, "completion_tokens": 2, "cost": 0.2}),
                "[DONE]",
            )
        return _reply(200, text=": processing\r\n\r\n" + frames, headers={"Content-Type": "text/event-stream"})

    async with _served(handle) as served:
        provider = OpenRouterProvider(
            "anthropic/claude",
            api_key="fixture-key",
            base_url=f"{served.url}/api/v1",
            client=served.client,
            provider_policy={"only": ["anthropic"]},
        )
        runtime = AgentRuntime(Agent(name="router", tools=(Tool(lookup),)), model_provider=provider)
        response = await runtime.run_turn(TurnRequest(prompt="Look up A-1"))

    assert response.status == "completed"
    assert response.text == "Shipped."
    assert invocations == ["A-1"]
    assert response.cost_usd == pytest.approx(0.3)
    assert response.usage is not None
    assert (response.usage.input_tokens, response.usage.output_tokens, response.usage.thought_tokens) == (50, 7, 3)
    assert response.messages[1].provider_replay is not None
    assert response.messages[1].provider_replay.state["routed_provider"] == "Anthropic"
    assert [sample.response_model for sample in runtime.telemetry.genai_recorder.samples] == [
        "anthropic/claude",
        "anthropic/claude",
    ]


async def test_openrouter_reasoning_replay_requires_matching_routing_policy() -> None:
    """Equivalent policies replay reasoning while a changed route receives visible history."""
    bodies: list[dict[str, Any]] = []
    reasoning = {"type": "reasoning.encrypted", "data": "opaque", "format": "anthropic-claude-v1", "index": 0}

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        delta = {"reasoning_details": [reasoning], "content": "Answer"} if len(bodies) == 1 else {"content": "Next"}
        return _reply(
            200,
            text=_sse(_choice(delta, "stop"), "[DONE]"),
            headers={"Content-Type": "text/event-stream"},
        )

    async with _served(handle) as served:
        agent = Agent(name="router")
        original = OpenRouterProvider(
            "fixture",
            base_url=served.url,
            client=served.client,
            replay_scope="routing",
            provider_policy={"order": ["anthropic", "google-vertex"], "data_collection": "deny"},
        )
        response = await AgentRuntime(agent, model_provider=original).run_turn(TurnRequest(prompt="First"))
        assert response.status == "completed"
        followup = TurnRequest(prompt="Follow up", messages=response.messages)
        equivalent = OpenRouterProvider(
            "fixture",
            base_url=served.url,
            client=served.client,
            replay_scope="routing",
            provider_policy={"data_collection": "deny", "order": ["anthropic", "google-vertex"]},
        )
        reordered = OpenRouterProvider(
            "fixture",
            base_url=served.url,
            client=served.client,
            replay_scope="routing",
            provider_policy={"data_collection": "deny", "order": ["google-vertex", "anthropic"]},
        )
        fallback = OpenRouterProvider(
            "fixture",
            base_url=served.url,
            client=served.client,
            replay_scope="routing",
            provider_policy={"data_collection": "deny", "order": ["anthropic", "google-vertex"]},
            request_options={"models": ["fixture", "backup"]},
        )
        for provider in (equivalent, reordered, fallback):
            assert (await AgentRuntime(agent, model_provider=provider).run_turn(followup)).status == "completed"

    assert bodies[1]["messages"][-2]["reasoning_details"] == [reasoning]
    for body in bodies[2:]:
        assert body["messages"][-2] == {"role": "assistant", "content": "Answer"}


@pytest.mark.parametrize("failure", ["truncated", "provider_error", "length", "missing_args"])
async def test_chat_stream_failure_never_dispatches_a_buffered_tool(failure: str) -> None:
    """A complete-looking function call is provisional until the stream completes successfully."""
    invocations: list[str] = []

    def lookup() -> str:
        invocations.append("run")
        return "done"

    def handle(request: WireRequest) -> WireResponse:
        call = {
            "index": 0,
            "id": "call_1",
            "function": {"name": "lookup", "arguments": "" if failure == "missing_args" else "{}"},
        }
        frames: list[dict[str, Any] | str] = [
            _choice({"tool_calls": [call]}, "length" if failure == "length" else "tool_calls")
        ]
        if failure == "provider_error":
            frames.append({"error": {"code": "upstream", "message": "unavailable"}})
        if failure != "truncated":
            frames.append("[DONE]")
        return _reply(200, text=_sse(*frames), headers={"Content-Type": "text/event-stream"})

    async with _served(handle) as served:
        provider = OpenAICompatibleProvider("fixture-model", profile="vllm", base_url=served.url, client=served.client)
        runtime = AgentRuntime(
            Agent(name="chat", tools=(Tool(lookup),)), model_provider=provider, retry_policy=RetryPolicy(max_attempts=1)
        )
        response = await runtime.run_turn(TurnRequest(prompt="Run the lookup"))

    assert response.status == "error"
    assert invocations == []


@pytest.mark.parametrize(
    ("profile", "endpoint"),
    [
        ("groq", "https://api.groq.com/openai/v1/chat/completions"),
        ("deepseek", "https://api.deepseek.com/chat/completions"),
        ("mistral", "https://api.mistral.ai/v1/chat/completions"),
        ("xai", "https://api.x.ai/v1/chat/completions"),
        ("vllm", "http://localhost:8000/v1/chat/completions"),
    ],
)
async def test_compatible_profiles_use_provider_endpoint(profile: ChatProfile, endpoint: str) -> None:
    """Each advertised profile makes an authenticated request with the shared framing."""

    def handle(request: WireRequest) -> WireResponse:
        assert request.target == urlsplit(endpoint).path
        assert request.header("authorization") == "Bearer fixture"
        payload = decode_json(request.body)
        assert payload["messages"] == [{"role": "user", "content": "Hello"}]
        assert payload["stream"] is True
        return _reply(
            200,
            text=_sse(_choice({"content": "World"}, "stop"), "[DONE]"),
            headers={"Content-Type": "text/event-stream"},
        )

    async with _served(handle) as served:
        assert OpenAICompatibleProvider("fixture", profile=profile).url == endpoint
        prefix = urlsplit(endpoint).path.removesuffix("/chat/completions")
        provider = OpenAICompatibleProvider(
            "fixture", profile=profile, api_key="fixture", base_url=served.url + prefix, client=served.client
        )
        response = await AgentRuntime(Agent(name="compatible"), model_provider=provider).run_turn(
            TurnRequest(prompt="Hello")
        )
    assert response.status == "completed"
    assert response.text == "World"
    assert response.usage is None


@pytest.mark.parametrize(
    ("profile", "reasoning_deltas", "history_field", "replayed"),
    [
        ("deepseek", [{"reasoning_content": "th"}, {"reasoning_content": "ink"}], "reasoning_content", "think"),
        (
            "mistral",
            [
                {"content": [{"type": "thinking", "thinking": [{"type": "text", "text": "think"}], "closed": False}]},
                {"content": [{"type": "thinking", "thinking": [], "closed": True, "signature": "signed"}]},
            ],
            "content",
            [
                {
                    "type": "thinking",
                    "thinking": [{"type": "text", "text": "think"}],
                    "closed": True,
                    "signature": "signed",
                },
                {"type": "text", "text": "World"},
            ],
        ),
    ],
)
async def test_compatible_reasoning_replays_only_to_originating_endpoint(
    profile: ChatProfile, reasoning_deltas: list[dict[str, Any]], history_field: str, replayed: Any
) -> None:
    """Native reasoning remains opaque to callers and scoped to its issuing endpoint."""
    bodies: list[dict[str, Any]] = []

    def handle(request: WireRequest) -> WireResponse:
        body = decode_json(request.body)
        bodies.append(body)
        if len(bodies) == 1:
            frames = _sse(
                *(_choice(delta) for delta in reasoning_deltas),
                _choice({"content": "World"}, "stop"),
                "[DONE]",
            )
        else:
            frames = _sse(_choice({"content": "Follow-up"}, "stop"), "[DONE]")
        return _reply(200, text=frames, headers={"Content-Type": "text/event-stream"})

    agent = Agent(name="compatible")
    async with _served(handle) as served:
        origin = OpenAICompatibleProvider(
            "fixture", profile=profile, base_url=f"{served.url}/v1", client=served.client, replay_scope="fixture"
        )
        other = OpenAICompatibleProvider(
            "fixture",
            profile=profile,
            base_url=f"{served.url}/elsewhere/v1",
            client=served.client,
            replay_scope="fixture",
        )
        runtime = AgentRuntime(agent, model_provider=origin)
        first = await runtime.run_turn(TurnRequest(prompt="Hello"))
        followup = TurnRequest(prompt="Continue", messages=first.messages)
        assert (await runtime.run_turn(followup)).status == "completed"
        assert (await AgentRuntime(agent, model_provider=other).run_turn(followup)).status == "completed"

    assert first.text == "World"
    assert bodies[1]["messages"][-2][history_field] == replayed
    assert bodies[2]["messages"][-2] == {"role": "assistant", "content": "World"}


async def test_mistral_handoff_aliases_foreign_tool_ids_and_preserves_native_replay() -> None:
    """Cross-provider history keeps ID correlation and leaves signed native replay intact."""
    bodies: list[dict[str, Any]] = []
    incoming_ids = ("call_from_openai", "4eda23cab", "é12345678")
    native_call_id = "native_mistral_call"
    thinking = {"type": "thinking", "thinking": [{"type": "text", "text": "think"}], "signature": "signed"}
    calls = tuple(ToolCall(id=call_id, name="lookup", arguments={"query": call_id}) for call_id in incoming_ids)
    history = (
        AgentMessage(role="user", content="Find records"),
        AgentMessage(
            role="assistant",
            tool_calls=calls,
            provider_replay=ProviderReplay(
                provider_key="openai:chat.completions", model="example", state={"reasoning_details": ["opaque"]}
            ),
        ),
        *(AgentMessage(role="tool", tool_call_id=call_id, content=call_id) for call_id in incoming_ids),
    )

    def lookup(query: str) -> str:
        return query

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        if len(bodies) == 1:
            call = {"id": native_call_id, "index": 0, "function": {"name": "lookup", "arguments": '{"query":"local"}'}}
            delta = {"content": [thinking], "tool_calls": [call]}
            stream = _sse(_choice(delta, "tool_calls"), "[DONE]")
        else:
            stream = _sse(_choice({"content": "Complete"}, "stop"), "[DONE]")
        return _reply(200, text=stream, headers={"Content-Type": "text/event-stream"})

    async with _served(handle) as served:
        provider = OpenAICompatibleProvider("fixture", profile="mistral", base_url=served.url, client=served.client)
        runtime = AgentRuntime(Agent(name="mistral", tools=(Tool(lookup),)), model_provider=provider)
        response = await runtime.run_turn(TurnRequest(prompt="Continue", messages=history))

    assert response.status == "completed"
    first, followup = (body["messages"] for body in bodies)
    ids = [call["id"] for call in first[1]["tool_calls"]]
    assert len(set(ids)) == len(incoming_ids)
    assert all(len(call_id) == 9 and call_id.isascii() and call_id.isalnum() for call_id in ids)
    assert ids[1] == incoming_ids[1]
    assert ids == [message["tool_call_id"] for message in first[2:5]]
    assert first[1:5] == followup[1:5]
    assert followup[-2]["content"] == [thinking]
    assert followup[-2]["tool_calls"][0]["id"] == followup[-1]["tool_call_id"] == native_call_id
    assert [call.id for call in response.messages[1].tool_calls] == list(incoming_ids)


@pytest.mark.parametrize("truncate", [False, True])
async def test_ollama_ndjson_preserves_thinking_and_native_tool_result(truncate: bool) -> None:
    """Ollama results refer to the called function name and keep native thinking in replay."""
    bodies: list[dict[str, Any]] = []
    invocations: list[str] = []

    def lookup(city: str) -> dict[str, str]:
        invocations.append(city)
        return {"city": city}

    def handle(request: WireRequest) -> WireResponse:
        assert request.target == "/api/chat"
        payload = decode_json(request.body)
        assert payload["think"] is True
        bodies.append(payload)
        call = {"function": {"index": 0, "name": "lookup", "arguments": {"city": "Paris"}}}
        frames = [{"message": {"role": "assistant", "thinking": "private", "tool_calls": [call]}, "done": False}]
        if len(bodies) == 2:
            assistant, result = payload["messages"][-2:]
            assert assistant["tool_calls"] == [call]
            assert assistant["thinking"] == "private"
            assert result["tool_name"] == "lookup"
            assert decode_json(result["content"]) == {"city": "Paris"}
            frames = [{"message": {"role": "assistant", "content": "Paris."}, "done": False}]
        if not truncate:
            terminal = {"done": True, "done_reason": "stop", "prompt_eval_count": 9, "eval_count": 4, "model": "qwen3"}
            if len(bodies) == 2:
                terminal["prompt_eval_cached_count"] = 4
            frames.append(terminal)
        return _reply(
            200, text="\n".join(map(encode_json, frames)) + "\n", headers={"Content-Type": "application/x-ndjson"}
        )

    async with _served(handle) as served:
        provider = OllamaProvider("qwen3", base_url=served.url, client=served.client, think=True)
        runtime = AgentRuntime(
            Agent(name="local", tools=(Tool(lookup),)),
            model_provider=provider,
            retry_policy=RetryPolicy(max_attempts=1),
        )
        response = await runtime.run_turn(TurnRequest(prompt="Look up Paris"))

    if truncate:
        assert response.status == "error"
        assert invocations == []
    else:
        assert response.status == "completed"
        assert response.text == "Paris."
        assert invocations == ["Paris"]
        assert response.usage is not None
        assert (response.usage.input_tokens, response.usage.output_tokens) == (18, 8)
        assert response.usage.cached_input_tokens == 4
        assert [sample.cached_input_tokens for sample in runtime.telemetry.genai_recorder.samples] == [0, 4]


async def test_chat_history_is_identical_with_and_without_reuse() -> None:
    """A provider that reuses fragments sends the history a new provider builds."""
    bodies: list[dict[str, Any]] = []

    def lookup(order: str) -> dict[str, Any]:
        return {"order": order, "rows": _ROWS}

    def make_provider(client: AsyncHttpClient, base_url: str) -> OpenAICompatibleProvider:
        return OpenAICompatibleProvider(
            "fixture", profile="vllm", base_url=base_url, client=client, replay_scope="fixture"
        )

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        stream = _chat_tool_step("call_1", "A-1") if len(bodies) == 1 else _CHAT_STOP[0]
        return _reply(200, text=stream, headers={"Content-Type": "text/event-stream"})

    async with _served(handle) as served:
        runtime = AgentRuntime(
            Agent(name="chat", tools=(Tool(lookup),)), model_provider=make_provider(served.client, served.url)
        )
        response = await runtime.run_turn(TurnRequest(prompt="Look up A-1"))
        fresh = await _fresh_wire(make_provider, served, response.messages[:-1], _CHAT_STOP)

    assert response.status == "completed"
    assert len(bodies) == 2
    assert len(bodies[1]["messages"][-1]["content"]) >= 16 * 1024
    assert bodies[1]["messages"] == fresh


async def test_chat_history_encodes_each_tool_result_once_per_turn(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unchanged tool results and call arguments are serialized on their first step only."""
    bodies: list[dict[str, Any]] = []
    encoded: list[Any] = []
    history = (
        AgentMessage(role="user", content="Look up A-0"),
        AgentMessage(role="assistant", tool_calls=(ToolCall(id="call_0", name="lookup", arguments={"order": "A-0"}),)),
        AgentMessage(
            role="tool",
            tool_call_id="call_0",
            tool_result=ToolResult(call_id="call_0", name="lookup", output={"order": "A-0", "rows": _ROWS}),
        ),
    )

    def counting_encode(value: Any) -> str:
        encoded.append(value)
        return encode_json(value)

    def lookup(order: str) -> dict[str, Any]:
        return {"order": order, "rows": _ROWS}

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        step = len(bodies)
        stream = _chat_tool_step(f"call_{step}", f"A-{step}") if step < 3 else _CHAT_STOP[0]
        return _reply(200, text=stream, headers={"Content-Type": "text/event-stream"})

    monkeypatch.setattr("vertebra.agent.providers.chat.encode_json", counting_encode)
    async with _served(handle) as served:
        provider = OpenAICompatibleProvider("fixture", profile="vllm", base_url=served.url, client=served.client)
        runtime = AgentRuntime(Agent(name="chat", tools=(Tool(lookup),)), model_provider=provider)
        response = await runtime.run_turn(TurnRequest(prompt="Then A-1 and A-2", messages=history))

    assert response.status == "completed"
    assert [len(body["messages"]) for body in bodies] == [4, 6, 8]
    assert sorted(value["order"] for value in encoded if "rows" in value) == ["A-0", "A-1", "A-2"]
    assert [value for value in encoded if "rows" not in value] == [{"order": "A-0"}]
    results = [message for message in bodies[2]["messages"] if message["role"] == "tool"]
    assert [decode_json(message["content"])["order"] for message in results] == ["A-0", "A-1", "A-2"]


async def test_mistral_aliases_stay_correct_when_reused() -> None:
    """A later call ID that takes an alias moves that alias on every affected message."""
    bodies: list[dict[str, Any]] = []
    incoming_ids = ("call_from_openai", "4eda23cab", "é12345678")
    colliding_id = sha256(f"{incoming_ids[0]}:1".encode()).hexdigest()[:9]
    calls = tuple(ToolCall(id=call_id, name="lookup", arguments={"query": call_id}) for call_id in incoming_ids)
    history = (
        AgentMessage(role="user", content="Find records"),
        AgentMessage(
            role="assistant",
            tool_calls=calls,
            provider_replay=ProviderReplay(
                provider_key="openai:chat.completions", model="example", state={"reasoning_details": ["opaque"]}
            ),
        ),
        *(AgentMessage(role="tool", tool_call_id=call_id, content=call_id) for call_id in incoming_ids),
    )

    def lookup(query: str) -> str:
        return query

    def make_provider(client: AsyncHttpClient, base_url: str) -> OpenAICompatibleProvider:
        return OpenAICompatibleProvider(
            "fixture", profile="mistral", base_url=base_url, client=client, replay_scope="fixture"
        )

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        if len(bodies) == 1:
            call = {"id": "native_mistral_call", "index": 0, "function": {"name": "lookup", "arguments": "{}"}}
            stream = _sse(_choice({"tool_calls": [call]}, "tool_calls"), "[DONE]")
        else:
            stream = _CHAT_STOP[0]
        return _reply(200, text=stream, headers={"Content-Type": "text/event-stream"})

    async with _served(handle) as served:
        provider = make_provider(served.client, served.url)
        runtime = AgentRuntime(Agent(name="mistral", tools=(Tool(lookup),)), model_provider=provider)
        first = await runtime.run_turn(TurnRequest(prompt="Continue", messages=history))
        extended = (
            *first.messages,
            AgentMessage(
                role="assistant", tool_calls=(ToolCall(id=colliding_id, name="lookup", arguments={"query": "late"}),)
            ),
            AgentMessage(role="tool", tool_call_id=colliding_id, content="late"),
        )
        second = await runtime.run_turn(TurnRequest(prompt="Again", messages=extended))
        fresh_first = await _fresh_wire(make_provider, served, first.messages[:-1], _CHAT_STOP)
        fresh_second = await _fresh_wire(make_provider, served, second.messages[:-1], _CHAT_STOP)

    assert first.status == second.status == "completed"
    reused, moved = bodies[1]["messages"], bodies[2]["messages"]
    assert reused == fresh_first
    assert moved == fresh_second
    assert reused[2]["tool_call_id"] == colliding_id
    assert moved[2]["tool_call_id"] == moved[1]["tool_calls"][0]["id"] != colliding_id
    assert moved[3:5] == reused[3:5]
    wire_ids = [call["id"] for message in moved for call in message.get("tool_calls", ())]
    assert len(set(wire_ids)) == len(wire_ids) == 5
    assert sorted(wire_ids) == sorted(message["tool_call_id"] for message in moved if message["role"] == "tool")


async def test_ollama_history_reuses_fragments_and_keeps_tool_names() -> None:
    """Reused Ollama fragments keep each result paired with its called function name."""
    bodies: list[dict[str, Any]] = []
    cities = ("Paris", "Rome")

    def lookup(city: str) -> dict[str, Any]:
        return {"city": city, "rows": _ROWS}

    def make_provider(client: AsyncHttpClient, base_url: str) -> OllamaProvider:
        return OllamaProvider("qwen3", base_url=base_url, client=client, replay_scope="fixture")

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        if len(bodies) > len(cities):
            return _reply(200, text=_OLLAMA_STOP[0], headers={"Content-Type": _OLLAMA_STOP[1]})
        call = {"function": {"index": 0, "name": "lookup", "arguments": {"city": cities[len(bodies) - 1]}}}
        frames = [
            {"message": {"role": "assistant", "tool_calls": [call]}, "done": False},
            {"done": True, "done_reason": "stop"},
        ]
        return _reply(
            200, text="\n".join(map(encode_json, frames)) + "\n", headers={"Content-Type": "application/x-ndjson"}
        )

    async with _served(handle) as served:
        runtime = AgentRuntime(
            Agent(name="local", tools=(Tool(lookup),)), model_provider=make_provider(served.client, served.url)
        )
        response = await runtime.run_turn(TurnRequest(prompt="Look up two cities"))
        fresh_partial = await _fresh_wire(make_provider, served, response.messages[:3], _OLLAMA_STOP)
        fresh_full = await _fresh_wire(make_provider, served, response.messages[:-1], _OLLAMA_STOP)

    assert response.status == "completed"
    assert len(bodies) == 3
    assert bodies[1]["messages"] == fresh_partial
    assert bodies[2]["messages"] == fresh_full
    results = [message for message in bodies[2]["messages"] if message["role"] == "tool"]
    assert [message["tool_name"] for message in results] == ["lookup", "lookup"]
    assert [decode_json(message["content"])["city"] for message in results] == list(cities)


def test_wire_history_memo_is_bounded_and_identity_keyed() -> None:
    """The memo hits only for the same message object and variant, within its capacity."""
    built: list[tuple[str, str]] = []
    first, second, third = (AgentMessage(role="user", content=text) for text in ("a", "b", "c"))

    def build_for(variant: str) -> Callable[[AgentMessage], dict[str, str]]:
        def build(message: AgentMessage) -> dict[str, str]:
            built.append((message.text_content, variant))
            return {"content": message.text_content, "variant": variant}

        return build

    def fail(message: AgentMessage) -> dict[str, str]:
        raise RuntimeError(message.text_content)

    memo = WireHistoryMemo(capacity=2)
    cached = memo.fragment(first, "x", build_for("x"))
    assert memo.fragment(first, "x", build_for("x")) is cached
    assert built == [("a", "x")]

    equal_copy = AgentMessage(role="user", content="a")
    assert equal_copy == first
    rebuilt = memo.fragment(equal_copy, "x", build_for("x"))
    assert rebuilt == cached and rebuilt is not cached

    other_variant = memo.fragment(first, "y", build_for("y"))
    assert other_variant == {"content": "a", "variant": "y"}
    assert memo.fragment(first, "y", build_for("y")) is other_variant

    built.clear()
    memo = WireHistoryMemo(capacity=2)
    for message in (first, second, first, third, first, second):
        memo.fragment(message, "x", build_for("x"))
    assert built == [("a", "x"), ("b", "x"), ("c", "x"), ("b", "x")]

    built.clear()
    memo = WireHistoryMemo(capacity=2)
    with pytest.raises(RuntimeError, match="a"):
        memo.fragment(first, "x", fail)
    assert memo.fragment(first, "x", build_for("x")) == {"content": "a", "variant": "x"}
    assert built == [("a", "x")]

    with pytest.raises(ValueError, match="capacity"):
        WireHistoryMemo(capacity=0)


@pytest.mark.parametrize("provider_kind", ["openai", "openrouter"])
@pytest.mark.parametrize(
    ("request_options", "generation", "expected_present", "expected_absent"),
    [
        ({}, None, {}, ("temperature", "max_tokens", "top_p", "top_k", "stop")),
        (
            {"temperature": 0.7, "max_tokens": 512, "top_p": 0.9, "stop": ["END"], "seed": 7},
            None,
            {"temperature": 0.7, "max_tokens": 512, "top_p": 0.9, "stop": ["END"], "seed": 7},
            ("top_k",),
        ),
        (
            {"temperature": 0.7, "max_tokens": 512, "top_p": 0.9, "stop": ["END"], "seed": 7},
            GenerationOptions(temperature=0.0, max_tokens=256, top_k=40, stop_sequences=("HALT", "STOP")),
            {"temperature": 0.0, "max_tokens": 256, "top_p": 0.9, "stop": ["HALT", "STOP"], "seed": 7},
            ("top_k",),
        ),
        (
            {"stop": ["END"], "seed": 7},
            GenerationOptions(stop_sequences=()),
            {"seed": 7},
            ("temperature", "max_tokens", "top_p", "top_k", "stop"),
        ),
    ],
    ids=["unset", "defaults-only", "per-request-overlay", "empty-stop-clears-default"],
)
async def test_chat_providers_forward_generation_options_without_mutation(
    provider_kind: str,
    request_options: dict[str, Any],
    generation: GenerationOptions | None,
    expected_present: dict[str, Any],
    expected_absent: tuple[str, ...],
) -> None:
    """Chat Completions providers emit constructor options and per-turn overrides without mutating state."""
    bodies: list[dict[str, Any]] = []
    caller_options = {key: list(value) if isinstance(value, list) else value for key, value in request_options.items()}
    snapshot = {key: list(value) if isinstance(value, list) else value for key, value in caller_options.items()}

    def handle(_request: WireRequest) -> WireResponse:
        bodies.append(decode_json(_request.body))
        return _reply(200, text=_CHAT_STOP[0], headers={"Content-Type": _CHAT_STOP[1]})

    async with _served(handle) as served:
        provider: OpenAICompatibleProvider = (
            OpenRouterProvider(
                "fixture",
                api_key="test-token-placeholder",
                base_url=f"{served.url}/api/v1",
                client=served.client,
                request_options=caller_options or None,
            )
            if provider_kind == "openrouter"
            else OpenAICompatibleProvider(
                "fixture",
                api_key="test-token-placeholder",
                base_url=f"{served.url}/v1",
                client=served.client,
                request_options=caller_options or None,
            )
        )
        runtime = AgentRuntime(Agent(name="chat"), model_provider=provider)
        first = await runtime.run_turn(TurnRequest(prompt="First", generation_options=generation))
        second = await runtime.run_turn(TurnRequest(prompt="Second"))

    assert first.status == second.status == "completed"
    assert caller_options == snapshot
    assert len(bodies) == 2
    first_payload, second_payload = bodies
    for key, value in expected_present.items():
        assert first_payload[key] == value
    for key in expected_absent:
        assert key not in first_payload
    for key, value in snapshot.items():
        assert second_payload[key] == value
    if "stop" in first_payload and "stop" in second_payload:
        assert second_payload["stop"] == snapshot["stop"]


@pytest.mark.parametrize(
    ("options", "generation", "expected_options"),
    [
        (None, None, None),
        (
            {"num_ctx": 8192, "temperature": 0.7, "num_predict": 512, "top_p": 0.9, "top_k": 40, "stop": ["END"]},
            None,
            {"num_ctx": 8192, "temperature": 0.7, "num_predict": 512, "top_p": 0.9, "top_k": 40, "stop": ["END"]},
        ),
        (
            {"num_ctx": 8192, "temperature": 0.7, "num_predict": 512, "top_p": 0.9, "top_k": 40, "stop": ["END"]},
            GenerationOptions(temperature=0.0, max_tokens=256, top_p=0.5, top_k=20, stop_sequences=("HALT", "STOP")),
            {
                "num_ctx": 8192,
                "temperature": 0.0,
                "num_predict": 256,
                "top_p": 0.5,
                "top_k": 20,
                "stop": ["HALT", "STOP"],
            },
        ),
        (
            {"num_ctx": 4096, "stop": ["END"]},
            GenerationOptions(stop_sequences=()),
            {"num_ctx": 4096},
        ),
    ],
    ids=["unset", "defaults-only", "per-request-overlay", "empty-stop-clears-default"],
)
async def test_ollama_forwards_generation_options_without_mutation(
    options: dict[str, Any] | None,
    generation: GenerationOptions | None,
    expected_options: dict[str, Any] | None,
) -> None:
    """OllamaProvider merges constructor options and GenerationOptions into payload.options without mutation."""
    bodies: list[dict[str, Any]] = []
    caller_options = (
        {key: list(value) if isinstance(value, list) else value for key, value in options.items()}
        if options is not None
        else None
    )
    snapshot = (
        {key: list(value) if isinstance(value, list) else value for key, value in caller_options.items()}
        if caller_options is not None
        else None
    )

    def handle(request: WireRequest) -> WireResponse:
        bodies.append(decode_json(request.body))
        return _reply(200, text=_OLLAMA_STOP[0], headers={"Content-Type": _OLLAMA_STOP[1]})

    async with _served(handle) as served:
        provider = OllamaProvider("qwen3", base_url=served.url, client=served.client, options=caller_options)
        runtime = AgentRuntime(Agent(name="local"), model_provider=provider)
        first = await runtime.run_turn(TurnRequest(prompt="First", generation_options=generation))
        second = await runtime.run_turn(TurnRequest(prompt="Second"))

    assert first.status == second.status == "completed"
    assert caller_options == snapshot
    assert len(bodies) == 2
    first_payload, second_payload = bodies
    if expected_options is None:
        assert "options" not in first_payload
    else:
        assert first_payload["options"] == expected_options
    if snapshot is None:
        assert "options" not in second_payload
    else:
        assert second_payload["options"] == snapshot


@pytest.mark.parametrize("provider_kind", ["openai", "openrouter"])
@pytest.mark.parametrize("field", ["model", "messages", "stream", "tools", "provider"])
def test_chat_providers_reject_reserved_request_fields(provider_kind: str, field: str) -> None:
    """Chat Completions providers reject request_options that override runtime request fields."""
    with pytest.raises(ValueError, match="runtime request fields"):
        if provider_kind == "openrouter":
            OpenRouterProvider("fixture", api_key="test-token-placeholder", request_options={field: "override"})
        else:
            OpenAICompatibleProvider("fixture", api_key="test-token-placeholder", request_options={field: "override"})


@pytest.mark.parametrize("provider_kind", ["openai", "openrouter", "ollama"])
async def test_chat_and_ollama_reject_non_generation_options_context_metadata(provider_kind: str) -> None:
    """Chat and Ollama providers fail loudly when agent.generation_options metadata is not GenerationOptions."""

    def handle(_request: WireRequest) -> WireResponse:
        return _reply(200, text=_CHAT_STOP[0], headers={"Content-Type": _CHAT_STOP[1]})

    async with _served(handle) as served:
        provider: OpenAICompatibleProvider | OllamaProvider
        if provider_kind == "ollama":
            provider = OllamaProvider("qwen3", base_url=served.url, client=served.client)
        elif provider_kind == "openrouter":
            provider = OpenRouterProvider(
                "fixture", api_key="test-token-placeholder", base_url=f"{served.url}/api/v1", client=served.client
            )
        else:
            provider = OpenAICompatibleProvider(
                "fixture", api_key="test-token-placeholder", base_url=f"{served.url}/v1", client=served.client
            )
        context = AgentContext(metadata={GENERATION_OPTIONS_CONTEXT_KEY: {"temperature": 0.5}})
        with pytest.raises(TypeError, match="GenerationOptions"):
            async for _ in provider.stream_chat([], (), "", context=context):
                pass


class _ChatSchema(msgspec.Struct):
    """Structured schema target for Chat Completions and Ollama parity checks."""

    title: str
    ok: bool


def _make_chat_or_ollama_provider(
    provider_kind: ChatProfile | Literal["ollama"],
    base_url: str,
    client: AsyncHttpClient | None,
) -> OpenAICompatibleProvider | OllamaProvider:
    if provider_kind == "ollama":
        return OllamaProvider("qwen3", base_url=base_url, client=client)
    if provider_kind == "openrouter":
        return OpenRouterProvider(
            "fixture", api_key="test-token-placeholder", base_url=f"{base_url}/api/v1", client=client
        )
    return OpenAICompatibleProvider(
        "fixture",
        profile=provider_kind,
        api_key="test-token-placeholder",
        base_url=f"{base_url}/v1",
        client=client,
    )


@pytest.mark.parametrize(
    ("provider_kind", "expected_thinking", "expected_caching", "expected_tiers", "tier", "expected_wire_tier"),
    [
        ("openai", False, True, ("standard", "flex", "priority"), "flex", "flex"),
        ("openai", False, True, ("standard", "flex", "priority"), "standard", "default"),
        ("deepseek", True, False, ("standard",), "standard", None),
        ("groq", False, False, ("standard",), "standard", None),
        ("openrouter", True, True, ("standard",), "standard", None),
        ("ollama", True, False, ("standard",), "standard", None),
    ],
)
async def test_chat_openrouter_and_ollama_options_multimodal_and_capabilities(
    provider_kind: ChatProfile | Literal["ollama"],
    expected_thinking: bool,
    expected_caching: bool,
    expected_tiers: tuple[ServiceTier, ...],
    tier: ServiceTier,
    expected_wire_tier: str | None,
) -> None:
    """Verify capabilities, output schemas, options, ServiceTier, multimodal parts, HTTP 529, and aclose."""
    bodies: list[dict[str, Any]] = []
    return_529 = False
    raw_image = b"\x89PNG\r\n"
    raw_pdf = b"%PDF-1.7"
    image_b64 = b64encode(raw_image).decode("ascii")
    pdf_b64 = b64encode(raw_pdf).decode("ascii")
    schema = GenerationOptions.schema_from(_ChatSchema)

    def lookup(item: str) -> str:
        return item

    def handle(request: WireRequest) -> WireResponse:
        if return_529:
            return WireResponse(status=529, chunks=(b"overloaded upstream",))
        bodies.append(decode_json(request.body))
        if provider_kind == "ollama":
            return _reply(200, text=_OLLAMA_STOP[0], headers={"Content-Type": _OLLAMA_STOP[1]})
        return _reply(200, text=_CHAT_STOP[0], headers={"Content-Type": _CHAT_STOP[1]})

    if provider_kind == "ollama":
        multimodal_message = AgentMessage(
            role="user",
            content=(
                TextPart(text="Inspect "),
                TextPart(text="image:"),
                BinaryPart(data=raw_image, mime_type="image/png"),
            ),
        )
    else:
        multimodal_message = AgentMessage(
            role="user",
            content=(
                TextPart(text="Inspect:", cache_control="ephemeral"),
                BinaryPart(data=raw_image, mime_type="image/png"),
                BinaryPart(data=raw_pdf, mime_type="application/pdf", filename="spec.pdf"),
                FileUriPart(uri="https://example.invalid/photo.jpg", mime_type="image/jpeg"),
            ),
        )
    plain_assistant = AgentMessage(role="assistant", content="Plain text stays str.")

    async with _served(handle) as served:
        provider = _make_chat_or_ollama_provider(provider_kind, served.url, served.client)
        assert provider.capabilities == ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=True,
            supports_thinking=expected_thinking,
            supports_prompt_caching=expected_caching,
            supported_service_tiers=expected_tiers,
        )

        options = GenerationOptions(
            temperature=0.0,
            max_tokens=96,
            top_p=0.5,
            top_k=12,
            stop_sequences=("HALT",),
            seed=0,
            output_schema=schema,
            tool_choice="lookup",
        )
        _ = [
            event
            async for event in provider.stream_chat(
                (multimodal_message, plain_assistant),
                (Tool(lookup),),
                "System.",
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

        owned = _make_chat_or_ollama_provider(provider_kind, served.url, None)
        owned._transport.open(
            served.url,
            headers={},
            payload={},
            dialect="ollama_ndjson" if provider_kind == "ollama" else "openai_chat",
        ).close()
        owned_client = owned._transport._client
        assert owned_client is not None
        await owned.aclose()
        assert owned_client.closed
        assert owned._transport._client is None

    sent = bodies[0]
    if provider_kind == "ollama":
        assert sent["format"] == schema
        assert sent["options"] == {
            "temperature": 0.0,
            "num_predict": 96,
            "top_p": 0.5,
            "top_k": 12,
            "seed": 0,
            "stop": ["HALT"],
        }
        assert sent["messages"] == [
            {"role": "system", "content": "System."},
            {"role": "user", "content": "Inspect image:", "images": [image_b64]},
            {"role": "assistant", "content": "Plain text stays str."},
        ]
    else:
        assert sent["temperature"] == 0.0
        assert sent["max_tokens"] == 96
        assert sent["top_p"] == 0.5
        assert sent["stop"] == ["HALT"]
        assert sent["seed"] == 0
        assert sent["tool_choice"] == {"type": "function", "function": {"name": "lookup"}}
        assert sent["response_format"] == {
            "type": "json_schema",
            "json_schema": {"name": "output", "schema": schema},
        }
        if expected_wire_tier is not None:
            assert sent["service_tier"] == expected_wire_tier
        else:
            assert "service_tier" not in sent
        expected_text_block: dict[str, Any] = {"type": "text", "text": "Inspect:"}
        if expected_caching:
            expected_text_block["cache_control"] = {"type": "ephemeral"}
        assert sent["messages"] == [
            {"role": "system", "content": "System."},
            {
                "role": "user",
                "content": [
                    expected_text_block,
                    {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{image_b64}"}},
                    {
                        "type": "file",
                        "file": {"file_data": f"data:application/pdf;base64,{pdf_b64}", "filename": "spec.pdf"},
                    },
                    {"type": "image_url", "image_url": {"url": "https://example.invalid/photo.jpg"}},
                ],
            },
            {"role": "assistant", "content": "Plain text stays str."},
        ]


@pytest.mark.parametrize(
    ("provider_kind", "bad_tier"),
    [
        ("openai", "deferred"),
        ("openrouter", "flex"),
        ("openrouter", "priority"),
        ("openrouter", "deferred"),
        ("deepseek", "priority"),
        ("ollama", "flex"),
        ("ollama", "priority"),
        ("ollama", "deferred"),
    ],
)
async def test_chat_and_ollama_reject_unsupported_service_tiers(
    provider_kind: ChatProfile | Literal["ollama"],
    bad_tier: ServiceTier,
) -> None:
    """Reject unsupported ServiceTier values across Chat Completions, OpenRouter, and Ollama."""
    async with _served(lambda _: _reply(200, text=_CHAT_STOP[0], headers={"Content-Type": _CHAT_STOP[1]})) as served:
        provider = _make_chat_or_ollama_provider(provider_kind, served.url, served.client)
        with pytest.raises(ValueError, match="service tier"):
            _ = [
                event
                async for event in provider.stream_chat(
                    (AgentMessage(role="user", content="Hi"),), (), "", service_tier=bad_tier
                )
            ]


@pytest.mark.parametrize("provider_kind", ["openai", "openrouter"])
@pytest.mark.parametrize(
    "field", ["model", "messages", "stream", "n", "tools", "functions", "function_call", "provider"]
)
async def test_chat_providers_reject_reserved_fields_in_generation_options_extra(
    provider_kind: ChatProfile,
    field: str,
) -> None:
    """Refuse _REQUEST_FIELDS overrides supplied inside generation_options.extra."""
    async with _served(lambda _: _reply(200, text=_CHAT_STOP[0], headers={"Content-Type": _CHAT_STOP[1]})) as served:
        provider = _make_chat_or_ollama_provider(provider_kind, served.url, served.client)
        with pytest.raises(ValueError, match="runtime request fields"):
            _ = [
                event
                async for event in provider.stream_chat(
                    (AgentMessage(role="user", content="Hi"),),
                    (),
                    "",
                    generation_options=GenerationOptions(extra={field: "override"}),
                )
            ]


@pytest.mark.parametrize(
    "bad_part",
    [
        BinaryPart(data=b"%PDF-1.7", mime_type="application/pdf"),
        FileUriPart(uri="https://example.invalid/photo.png", mime_type="image/png"),
    ],
)
async def test_ollama_rejects_non_image_binary_and_file_uri_parts(
    bad_part: BinaryPart | FileUriPart,
) -> None:
    """Ollama raises ValueError for non-image BinaryPart or any FileUriPart content."""
    async with _served(
        lambda _: _reply(200, text=_OLLAMA_STOP[0], headers={"Content-Type": _OLLAMA_STOP[1]})
    ) as served:
        provider = OllamaProvider("qwen3", base_url=served.url, client=served.client)
        with pytest.raises(ValueError):
            _ = [
                event async for event in provider.stream_chat((AgentMessage(role="user", content=(bad_part,)),), (), "")
            ]


async def test_t03_chat_keyless_local_hosted_keys_limits_and_tool_call_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep local chat endpoints keyless, require keys for hosted origins, forward limits, and validate tool IDs."""

    class _FakeSummary:
        usage = (1, 1, 0, 0, None)
        cost_usd = None
        complete = True
        finish_reason = "stop"
        response_model = "m"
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

    monkeypatch.setenv("OPENAI_API_KEY", "env-hosted-key")
    local_client = _CapturingClient()
    async with OpenAICompatibleProvider(
        "local-model",
        profile="openai",
        base_url="http://127.0.0.1:8000/v1",
        client=local_client,  # type: ignore[arg-type]
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=4.0,
        max_hops=5,
    ) as local_provider:
        assert local_provider.api_key is None
        _ = [b async for b in local_provider.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
        assert "Authorization" not in local_client.calls[0]["headers"]
        assert local_client.calls[0]["max_frame_bytes"] == 4096
        assert local_client.calls[0]["max_buffered_bytes"] == 8192
        assert local_client.calls[0]["timeout_s"] == 4.0

        with pytest.raises(ValueError, match="tool_call_id"):
            _ = [
                b
                async for b in local_provider.stream_chat_batches(
                    (AgentMessage(role="tool", tool_call_id="   ", content="x"),), (), ""
                )
            ]
        assert len(local_client.calls) == 1

    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    hosted_client = _CapturingClient()
    hosted = OpenAICompatibleProvider(
        "gpt-4o",
        profile="openai",
        base_url="https://api.openai.com:443/v1",
        client=hosted_client,  # type: ignore[arg-type]
    )
    with pytest.raises(ValueError, match="API key"):
        _ = [b async for b in hosted.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
    assert hosted_client.calls == []

    or_client = _CapturingClient()
    openrouter = OpenRouterProvider(
        "openai/gpt-4o",
        api_key="or-key",
        client=or_client,  # type: ignore[arg-type]
        max_frame_bytes=2048,
        max_buffered_bytes=4096,
        timeout_s=2.0,
        max_hops=3,
    )
    assert openrouter._transport.max_hops == 3
    _ = [b async for b in openrouter.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
    assert or_client.calls[0]["headers"]["Authorization"] == "Bearer or-key"
    assert or_client.calls[0]["max_frame_bytes"] == 2048


class _AnthropicFakeSummary:
    usage = (3, 2, 0, 0, None)
    cost_usd = None
    complete = True
    finish_reason = "end_turn"
    response_model = "claude-sonnet"
    tool_calls: list[Any] = []
    replay = None
    continuation_token = None


class _AnthropicFakeBatch:
    def __init__(self) -> None:
        self.deltas = [("delta", "ok")]
        self.first = True
        self.summary = _AnthropicFakeSummary()


class _AnthropicFakeStream:
    def __init__(self) -> None:
        self.closed = False

    async def next_batch(self) -> _AnthropicFakeBatch:
        return _AnthropicFakeBatch()

    def close(self) -> None:
        self.closed = True


class _AnthropicCapturingClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def provider_stream(self, url: str, **kwargs: Any) -> _AnthropicFakeStream:
        self.calls.append({"url": url, **kwargs})
        return _AnthropicFakeStream()

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize("bad_beta", [[""], ["   "], ["a,b"], ["bad\r\nheader"]])
def test_anthropic_rejects_invalid_beta_headers(bad_beta: list[str]) -> None:
    """Reject empty, whitespace, comma-separated, and CRLF anthropic_beta entries without echoing them."""
    with pytest.raises(ValueError) as beta_err:
        AnthropicProvider("claude", api_key="k", anthropic_beta=bad_beta)
    assert "bad" not in str(beta_err.value)


@pytest.mark.parametrize(
    "reserved",
    ["Host", "X-API-Key", "Anthropic-Version", "Anthropic-Beta", "Authorization", "Content-Type"],
)
def test_anthropic_rejects_reserved_extra_headers(reserved: str) -> None:
    """Reject reserved Anthropic extra header names without echoing the header value."""
    secret_val = "TOP_SECRET_HEADER_VALUE_42"
    with pytest.raises(ValueError) as res_err:
        AnthropicProvider("claude", api_key="k", extra_headers={reserved: secret_val})
    assert secret_val not in str(res_err.value)


async def test_anthropic_headers_are_validated_copied_and_protected() -> None:
    """Copy beta/extra headers, omit beta by default, reject reserved/invalid values without echoing them."""
    secret_val = "TOP_SECRET_HEADER_VALUE_42"
    with pytest.raises(ValueError) as bare_err:
        AnthropicProvider("claude", api_key="k", anthropic_beta="prompt-caching-2024-07-31")
    assert "prompt-caching" not in str(bare_err.value)

    with pytest.raises(ValueError) as dup_err:
        AnthropicProvider("claude", api_key="k", extra_headers={"X-Trace": secret_val, "x-trace": "other"})
    assert secret_val not in str(dup_err.value)

    with pytest.raises(ValueError) as crlf_err:
        AnthropicProvider("claude", api_key="k", extra_headers={"X-Custom": f"{secret_val}\r\nX-Injected: 1"})
    assert secret_val not in str(crlf_err.value)

    with pytest.raises(ValueError):
        AnthropicProvider("claude", api_key="k", extra_headers={"Bad Header": "ok"})

    betas = ["beta-one", "beta-two", "beta-one"]
    extras = {"X-Tenant": "acme"}
    client = _AnthropicCapturingClient()
    async with AnthropicProvider(
        "claude",
        base_url="http://127.0.0.1:9999/v1",
        anthropic_beta=betas,
        extra_headers=extras,
        client=cast("AsyncHttpClient", client),
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=3.0,
        max_hops=4,
    ) as provider:
        betas.append("mutated-beta")
        extras["X-Tenant"] = "mutated"

        with pytest.raises(ValueError, match="tool_call_id"):
            [
                b
                async for b in provider.stream_chat_batches(
                    (AgentMessage(role="tool", tool_call_id="  ", content="x"),), (), ""
                )
            ]
        assert client.calls == []

        batches = [b async for b in provider.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
        assert batches
        assert len(client.calls) == 1
        call = client.calls[0]
        assert call["headers"]["anthropic-beta"] == "beta-one,beta-two"
        assert call["headers"]["X-Tenant"] == "acme"
        assert "x-api-key" not in call["headers"]
        assert call["max_frame_bytes"] == 4096
        assert call["max_buffered_bytes"] == 8192
        assert call["timeout_s"] == 3.0

    default_client = _AnthropicCapturingClient()
    default_provider = AnthropicProvider(
        "claude", base_url="http://127.0.0.1:9999/v1", client=cast("AsyncHttpClient", default_client)
    )
    [b async for b in default_provider.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
    assert "anthropic-beta" not in default_client.calls[0]["headers"]


class _OllamaFakeSummary:
    usage = (3, 2, 0, 0, None)
    cost_usd = None
    complete = True
    finish_reason = "stop"
    response_model = "llama3"
    tool_calls: list[Any] = []
    replay = None
    continuation_token = None


class _OllamaFakeBatch:
    def __init__(self) -> None:
        self.deltas = [("delta", "ok")]
        self.first = True
        self.summary = _OllamaFakeSummary()


class _OllamaFakeStream:
    def __init__(self) -> None:
        self._done = False
        self.closed = False

    async def next_batch(self) -> _OllamaFakeBatch:
        self._done = True
        return _OllamaFakeBatch()

    def close(self) -> None:
        self.closed = True


class _OllamaCapturingClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def provider_stream(self, url: str, **kwargs: Any) -> _OllamaFakeStream:
        self.calls.append({"url": url, **kwargs})
        return _OllamaFakeStream()

    def close(self) -> None:
        self.closed = True


async def test_ollama_correlates_named_tool_results_and_enforces_ids_and_limits() -> None:
    """Reject missing/blank tool_call_id before I/O, correlate names by call ID, and forward limits outside body."""
    client = _OllamaCapturingClient()
    async with OllamaProvider(
        "llama3",
        base_url="http://127.0.0.1:11434",
        client=cast("AsyncHttpClient", client),
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=5.0,
        max_hops=3,
    ) as provider:
        missing_id: Sequence[AgentMessage] = (AgentMessage(role="tool", name="lookup", content="val"),)
        with pytest.raises(ValueError, match="tool_call_id"):
            [b async for b in provider.stream_chat_batches(missing_id, (), "")]
        assert client.calls == []

        blank_id: Sequence[AgentMessage] = (
            AgentMessage(role="tool", name="lookup", tool_call_id="   ", content="val"),
        )
        with pytest.raises(ValueError, match="tool_call_id"):
            [b async for b in provider.stream_chat_batches(blank_id, (), "")]
        assert client.calls == []

        unknown_id: Sequence[AgentMessage] = (AgentMessage(role="tool", tool_call_id="call-unknown", content="val"),)
        with pytest.raises(ValueError, match="tool name"):
            [b async for b in provider.stream_chat_batches(unknown_id, (), "")]
        assert client.calls == []

        correlated: Sequence[AgentMessage] = (
            AgentMessage(role="user", content="check"),
            AgentMessage(
                role="assistant",
                content="",
                tool_calls=(ToolCall(id="call-1", name="weather", arguments={"city": "NYC"}),),
            ),
            AgentMessage(
                role="tool",
                tool_call_id="call-1",
                tool_result=ToolResult(call_id="call-1", name="", output={"temp": 72}),
            ),
        )
        batches = [b async for b in provider.stream_chat_batches(correlated, (), "")]
        assert batches
        assert len(client.calls) == 1
        call = client.calls[0]
        assert "Authorization" not in call["headers"]
        assert call["max_frame_bytes"] == 4096
        assert call["max_buffered_bytes"] == 8192
        assert call["timeout_s"] == 5.0
        body = decode_json(call["body"])
        assert "max_frame_bytes" not in body
        assert "max_hops" not in body
        assert body["messages"][-1]["tool_name"] == "weather"
    assert not client.closed
