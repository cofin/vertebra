"""Wire tests for Chat Completions and native Ollama model adapters."""

from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from hashlib import sha256
from typing import Any
from urllib.parse import urlsplit

import msgspec
import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient
from vertebra.agent.agents import Agent, AgentMessage, ProviderReplay
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers.chat import ChatProfile, OpenAICompatibleProvider, OpenRouterProvider
from vertebra.agent.providers.ollama import OllamaProvider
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    "profile,endpoint",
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    "profile,reasoning_deltas,history_field,replayed",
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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
            built.append((message.content, variant))
            return {"content": message.content, "variant": variant}

        return build

    def fail(message: AgentMessage) -> dict[str, str]:
        raise RuntimeError(message.content)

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


@pytest.mark.anyio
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
        first = await runtime.run_turn(TurnRequest(prompt="First", generation=generation))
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


@pytest.mark.anyio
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
        first = await runtime.run_turn(TurnRequest(prompt="First", generation=generation))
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


@pytest.mark.anyio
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
