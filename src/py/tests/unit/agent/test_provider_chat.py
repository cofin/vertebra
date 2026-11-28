"""Wire tests for Chat Completions and native Ollama model adapters."""

from typing import Any

import pytest

from vertebra.agent.agents import Agent, AgentMessage, ProviderReplay
from vertebra.agent.core.schema import Tool, ToolCall
from vertebra.agent.providers.chat import ChatProfile, OpenAICompatibleProvider, OpenRouterProvider
from vertebra.agent.providers.ollama import OllamaProvider
from vertebra.agent.runtime import AgentRuntime, RetryPolicy, TurnRequest
from vertebra.utils.serializers import decode_json, encode_json


def _choice(delta: dict[str, Any], reason: str | None = None, **fields: Any) -> dict[str, Any]:
    return {"choices": [{"index": 0, "delta": delta, "finish_reason": reason}], **fields}


def _sse(*frames: dict[str, Any] | str) -> str:
    return "".join(f"data: {frame if isinstance(frame, str) else encode_json(frame)}\r\n\r\n" for frame in frames)


@pytest.mark.anyio
async def test_openrouter_replays_streamed_reasoning_and_reports_gateway_usage() -> None:
    """Tool follow-ups replay opaque blocks and count an accounting frame exactly once."""
    httpx = pytest.importorskip("httpx")
    bodies: list[dict[str, Any]] = []
    invocations: list[str] = []
    reasoning = {"type": "reasoning.encrypted", "data": "opaque", "format": "anthropic-claude-v1", "index": 0}
    summary = {"type": "reasoning.summary", "summary": "private summary", "index": 1}

    def lookup(order: str) -> dict[str, str]:
        invocations.append(order)
        return {"order": order, "state": "shipped"}

    def handle(request: Any) -> Any:
        assert str(request.url) == "https://openrouter.ai/api/v1/chat/completions"
        assert request.headers["authorization"] == "Bearer fixture-key"
        body = decode_json(request.content)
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
        return httpx.Response(200, text=": processing\r\n\r\n" + frames, headers={"Content-Type": "text/event-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = OpenRouterProvider(
            "anthropic/claude", api_key="fixture-key", client=client, provider_policy={"only": ["anthropic"]}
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
    httpx = pytest.importorskip("httpx")
    bodies: list[dict[str, Any]] = []
    reasoning = {"type": "reasoning.encrypted", "data": "opaque", "format": "anthropic-claude-v1", "index": 0}

    def handle(request: Any) -> Any:
        bodies.append(decode_json(request.content))
        delta = {"reasoning_details": [reasoning], "content": "Answer"} if len(bodies) == 1 else {"content": "Next"}
        return httpx.Response(
            200,
            text=_sse(_choice(delta, "stop"), "[DONE]"),
            headers={"Content-Type": "text/event-stream"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        agent = Agent(name="router")
        original = OpenRouterProvider(
            "fixture",
            client=client,
            replay_scope="routing",
            provider_policy={"order": ["anthropic", "google-vertex"], "data_collection": "deny"},
        )
        response = await AgentRuntime(agent, model_provider=original).run_turn(TurnRequest(prompt="First"))
        assert response.status == "completed"
        followup = TurnRequest(prompt="Follow up", messages=response.messages)
        equivalent = OpenRouterProvider(
            "fixture",
            client=client,
            replay_scope="routing",
            provider_policy={"data_collection": "deny", "order": ["anthropic", "google-vertex"]},
        )
        reordered = OpenRouterProvider(
            "fixture",
            client=client,
            replay_scope="routing",
            provider_policy={"data_collection": "deny", "order": ["google-vertex", "anthropic"]},
        )
        fallback = OpenRouterProvider(
            "fixture",
            client=client,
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
    httpx = pytest.importorskip("httpx")
    invocations: list[str] = []

    def lookup() -> str:
        invocations.append("run")
        return "done"

    def handle(request: Any) -> Any:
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
        return httpx.Response(200, text=_sse(*frames), headers={"Content-Type": "text/event-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = OpenAICompatibleProvider("fixture-model", profile="vllm", client=client)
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
    httpx = pytest.importorskip("httpx")

    def handle(request: Any) -> Any:
        assert str(request.url) == endpoint
        assert request.headers["authorization"] == "Bearer fixture"
        payload = decode_json(request.content)
        assert payload["messages"] == [{"role": "user", "content": "Hello"}]
        assert payload["stream"] is True
        return httpx.Response(
            200,
            text=_sse(_choice({"content": "World"}, "stop"), "[DONE]"),
            headers={"Content-Type": "text/event-stream"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = OpenAICompatibleProvider("fixture", profile=profile, api_key="fixture", client=client)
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
    httpx = pytest.importorskip("httpx")
    bodies: list[dict[str, Any]] = []

    def handle(request: Any) -> Any:
        body = decode_json(request.content)
        bodies.append(body)
        if len(bodies) == 1:
            frames = _sse(
                *(_choice(delta) for delta in reasoning_deltas),
                _choice({"content": "World"}, "stop"),
                "[DONE]",
            )
        else:
            frames = _sse(_choice({"content": "Follow-up"}, "stop"), "[DONE]")
        return httpx.Response(200, text=frames, headers={"Content-Type": "text/event-stream"})

    agent = Agent(name="compatible")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        origin = OpenAICompatibleProvider("fixture", profile=profile, client=client, replay_scope="fixture")
        other = OpenAICompatibleProvider(
            "fixture", profile=profile, base_url="https://elsewhere.example/v1", client=client, replay_scope="fixture"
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
    httpx = pytest.importorskip("httpx")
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

    def handle(request: Any) -> Any:
        bodies.append(decode_json(request.content))
        if len(bodies) == 1:
            call = {"id": native_call_id, "index": 0, "function": {"name": "lookup", "arguments": '{"query":"local"}'}}
            delta = {"content": [thinking], "tool_calls": [call]}
            stream = _sse(_choice(delta, "tool_calls"), "[DONE]")
        else:
            stream = _sse(_choice({"content": "Complete"}, "stop"), "[DONE]")
        return httpx.Response(200, text=stream, headers={"Content-Type": "text/event-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = OpenAICompatibleProvider("fixture", profile="mistral", client=client)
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
    httpx = pytest.importorskip("httpx")
    bodies: list[dict[str, Any]] = []
    invocations: list[str] = []

    def lookup(city: str) -> dict[str, str]:
        invocations.append(city)
        return {"city": city}

    def handle(request: Any) -> Any:
        assert str(request.url) == "http://localhost:11434/api/chat"
        payload = decode_json(request.content)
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
        return httpx.Response(
            200, text="\n".join(map(encode_json, frames)) + "\n", headers={"Content-Type": "application/x-ndjson"}
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = OllamaProvider("qwen3", client=client, think=True)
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
