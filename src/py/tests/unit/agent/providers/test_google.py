"""Unit tests for GoogleGenAIProvider across generateContent and Interactions APIs."""

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, cast

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, GcpTokenSnapshot, ProviderHTTPError
from vertebra.agent import (
    Agent,
    AgentMessage,
    AgentRuntime,
    GoogleGenAIProvider,
    ModelDelta,
    Tool,
    TurnRequest,
)
from vertebra.agent.agents import ProviderReplay
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json


def _gemini_sse(events: Sequence[Mapping[str, Any]]) -> WireResponse:
    return WireResponse(
        headers=(("content-type", "text/event-stream"),),
        chunks=tuple(f"data: {encode_json(event)}\n\n".encode() for event in events),
    )


class _GoogleCapture:
    """Record decoded Gemini request bodies and serve scripted SSE events."""

    def __init__(self, reply: Callable[[WireRequest, dict[str, Any], int], Sequence[Mapping[str, Any]]]) -> None:
        self.reply = reply
        self.requests: list[dict[str, Any]] = []
        self.wire: list[WireRequest] = []

    def __call__(self, request: WireRequest) -> WireResponse:
        body = decode_json(request.body)
        self.requests.append(body)
        self.wire.append(request)
        return _gemini_sse(self.reply(request, body, len(self.requests)))


class _FixtureTokenCache:
    """Async token cache double returning a fixed Vertex access token."""

    def __init__(self) -> None:
        self.invalidated: list[int] = []

    async def get_token(self) -> GcpTokenSnapshot:
        return GcpTokenSnapshot(
            access_token="fixture-access-token", expires_at_unix_ms=2**62, generation=1, quota_project_id=None
        )

    def invalidate(self, generation: int) -> None:
        self.invalidated.append(generation)


@pytest.mark.anyio
@pytest.mark.parametrize("vertexai", [False, True])
async def test_google_generate_content_replays_signed_calls_and_reports_terminal_usage(vertexai: bool) -> None:
    model = "gemini-3.8-flash" if vertexai else "gemini-4-hydrogen"
    signed_parts: list[dict[str, Any]] = [
        {"text": "Checking ", "thought": True},
        {"functionCall": {"name": "find_item", "args": {"key": "x"}}, "thoughtSignature": "/wA="},
        {"functionCall": {"name": "find_item", "args": {"key": "y"}}},
    ]

    def reply(request: WireRequest, body: dict[str, Any], count: int) -> list[dict[str, Any]]:
        assert request.target.endswith(f"/models/{model}:streamGenerateContent?alt=sse")
        if vertexai:
            assert request.target.startswith("/v1beta1/projects/fixture-project/locations/us-central1/")
            assert request.header("authorization") == "Bearer fixture-access-token"
        else:
            assert request.target.startswith("/v1beta/models/")
            assert request.header("x-goog-api-key") == "fixture-key"
        if count == 1:
            chunks: list[dict[str, Any]] = [
                {
                    "candidates": [{"content": {"role": "model", "parts": [part]}}],
                    "usageMetadata": {"promptTokenCount": 11, "candidatesTokenCount": 1},
                }
                for part in signed_parts
            ]
            chunks.append(
                {
                    "candidates": [{"finishReason": "STOP"}],
                    "usageMetadata": {
                        "promptTokenCount": 11,
                        "candidatesTokenCount": 5,
                        "thoughtsTokenCount": 3,
                        "cachedContentTokenCount": 2,
                    },
                    "modelVersion": f"{model}-resolved",
                }
            )
            return chunks
        return [
            {
                "candidates": [{"content": {"role": "model", "parts": [{"text": "Items "}]}}],
                "usageMetadata": {"promptTokenCount": 17, "candidatesTokenCount": 1},
            },
            {
                "candidates": [{"content": {"role": "model", "parts": [{"text": "found."}]}, "finishReason": "STOP"}],
                "usageMetadata": {"promptTokenCount": 17, "candidatesTokenCount": 7},
            },
        ]

    def find_item(key: str) -> dict[str, str]:
        return {"key": key}

    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        if vertexai:
            provider = GoogleGenAIProvider(
                model=model,
                project="fixture-project",
                location="us-central1",
                base_url=server.url,
                client=AsyncHttpClient(),
                token_cache=cast("Any", _FixtureTokenCache()),
            )
        else:
            provider = GoogleGenAIProvider(api_key="fixture-key", base_url=server.url, client=AsyncHttpClient())
        agent = Agent(
            name="finder",
            system_instruction="Use the catalog.",
            tools=(Tool(find_item, description="Find a catalog item."),),
        )
        assert agent.model == "gemini-4-hydrogen"
        assert provider.model == model
        runtime = AgentRuntime(agent=agent, model_provider=provider)
        response = await runtime.run_turn(
            TurnRequest(
                message="Find x and y.",
                history=(
                    AgentMessage(role="user", content="Is the catalog available?"),
                    AgentMessage(role="assistant", content="Yes."),
                ),
            )
        )

    assert response.status == "completed"
    assert response.text == "Items found."
    assert response.usage == GenAiUsage(input_tokens=28, output_tokens=12, thought_tokens=3, cached_input_tokens=2)
    assert [item.output for item in response.tool_results] == [{"key": "x"}, {"key": "y"}]
    assert len(capture.requests) == 2
    first, second = capture.requests
    assert first["systemInstruction"]["parts"] == [{"text": "Use the catalog."}]
    assert first["tools"][0]["functionDeclarations"][0]["name"] == "find_item"
    assert first["contents"] == [
        {"role": "user", "parts": [{"text": "Is the catalog available?"}]},
        {"role": "model", "parts": [{"text": "Yes."}]},
        {"role": "user", "parts": [{"text": "Find x and y."}]},
    ]
    replayed = second["contents"][3]
    assert replayed["role"] == "model"
    assert replayed["parts"] == signed_parts
    assert second["contents"][4]["parts"] == [
        {"functionResponse": {"name": "find_item", "response": {"output": {"key": key}}}} for key in ("x", "y")
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("tool_fails", [False, True])
async def test_google_interactions_replays_stateless_steps_with_fragmented_call_arguments(tool_fails: bool) -> None:
    thought = {"type": "thought", "signature": "/wA="}
    call = {"type": "function_call", "id": "provider-call-1", "name": "find_item", "arguments": {"key": "x"}}

    def reply(request: WireRequest, body: dict[str, Any], count: int) -> list[dict[str, Any]]:
        assert request.target == "/v1beta/interactions"
        assert request.header("accept") == "text/event-stream"
        if count == 1:
            events: list[dict[str, Any]] = [
                {"event_type": "step.start", "index": 0, "step": {"type": "thought"}},
                {"event_type": "step.delta", "index": 0, "delta": {"type": "thought_signature", "signature": "/wA="}},
                {"event_type": "step.stop", "index": 0},
                {"event_type": "step.start", "index": 1, "step": {**call, "arguments": {}}},
                {"event_type": "step.delta", "index": 1, "delta": {"type": "arguments_delta", "arguments": '{"key"'}},
                {"event_type": "step.delta", "index": 1, "delta": {"type": "arguments_delta", "arguments": ':"x"}'}},
                {"event_type": "step.stop", "index": 1},
            ]
            status, usage = "requires_action", {"total_input_tokens": 14, "total_output_tokens": 8}
        else:
            events = [
                {
                    "event_type": "step.start",
                    "index": 0,
                    "step": {"type": "model_output", "content": [{"type": "text", "text": "Failed "}]},
                },
                {"event_type": "step.delta", "index": 0, "delta": {"type": "text", "text": "look"}},
                {"event_type": "step.stop", "index": 0},
            ]
            status, usage = "completed", {"total_input_tokens": 16, "total_output_tokens": 9}
        interaction: dict[str, Any] = {"status": status, "model": "gemini-3.8-flash-resolved", "usage": usage}
        if count == 2:
            interaction["steps"] = [{"type": "model_output", "content": [{"type": "text", "text": "Failed lookup."}]}]
        events.append({"event_type": "interaction.completed", "interaction": interaction})
        return events

    def find_item(key: str) -> dict[str, list[str]]:
        if tool_fails:
            raise ValueError(f"No item {key}")
        return {"items": [key]}

    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(
            api_key="fixture-key", api_mode="interactions", base_url=server.url, client=AsyncHttpClient()
        )
        runtime = AgentRuntime(agent=Agent(name="finder", tools=(Tool(find_item),)), model_provider=provider)
        response = await runtime.run_turn(TurnRequest(message="Find x."))

    requests = capture.requests
    assert response.status == "completed"
    assert response.text == "Failed lookup."
    assert response.usage == GenAiUsage(input_tokens=30, output_tokens=17)
    assert len(requests) == 2
    assert all(body["store"] is False and "previous_interaction_id" not in body for body in requests)
    assert requests[1]["input"][:3] == [*requests[0]["input"], thought, call]
    assert requests[1]["input"][3] == {
        "type": "function_result",
        "call_id": "provider-call-1",
        "name": "find_item",
        "is_error": tool_fails,
        "result": response.tool_results[0].error if tool_fails else {"items": ["x"]},
    }


def test_google_interactions_rejects_single_region_vertex_configuration() -> None:
    with pytest.raises(ValueError, match="global, us, or eu"):
        GoogleGenAIProvider(vertexai=True, project="fixture-project", location="us-central1", api_mode="interactions")


@pytest.mark.anyio
@pytest.mark.parametrize("api_mode", ["generate_content", "interactions"])
@pytest.mark.parametrize(
    ("model", "thinking", "selected_model", "level"),
    [
        (None, False, "gemini-4-hydrogen", "LOW"),
        (None, True, "gemini-4-neon", "HIGH"),
        ("custom-model", True, "custom-model", None),
    ],
)
async def test_google_model_selection_and_authoritative_terminal_output(
    api_mode: Literal["generate_content", "interactions"],
    model: str | None,
    thinking: bool,
    selected_model: str,
    level: str | None,
) -> None:
    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        if api_mode == "generate_content":
            assert request.target.endswith(f"/models/{selected_model}:streamGenerateContent?alt=sse")
            assert payload["generationConfig"].get("thinkingConfig") == (
                {"thinkingLevel": level} if level is not None else None
            )
            return [
                {
                    "candidates": [
                        {"content": {"role": "model", "parts": [{"text": "Ready."}]}, "finishReason": "STOP"}
                    ],
                    "usageMetadata": {"promptTokenCount": 3},
                }
            ]
        assert payload["model"] == selected_model
        assert payload.get("generation_config") == ({"thinking_level": level.lower()} if level else None)
        return [
            {
                "event_type": "interaction.completed",
                "interaction": {
                    "status": "completed",
                    "steps": [{"type": "model_output", "content": [{"type": "text", "text": "Ready."}]}],
                    "usage": {"total_input_tokens": 3},
                },
            }
        ]

    async with WireServer(_GoogleCapture(reply)) as server:
        provider = GoogleGenAIProvider(
            model,
            api_key="fixture-key",
            api_mode=api_mode,
            thinking=thinking,
            base_url=server.url,
            client=AsyncHttpClient(),
        )
        response = await AgentRuntime(model_provider=provider).run_turn(TurnRequest(message="Are you ready?"))

    assert response.status == "completed"
    assert response.text == "Ready."
    assert response.usage is None


@pytest.mark.anyio
@pytest.mark.parametrize("api_mode", ["generate_content", "interactions"])
async def test_google_continuation_joins_output_and_counts_each_hop_once(
    api_mode: Literal["generate_content", "interactions"],
) -> None:
    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        continued = count == 2
        text = "part two" if continued else "part one "
        input_tokens = 7 if continued else 4
        output_tokens = 5 if continued else 3
        if api_mode == "generate_content":
            if continued:
                assert payload["continuationToken"] == "aG9w"
            candidate: dict[str, Any] = {
                "content": {"role": "model", "parts": [{"text": text}]},
                "finishReason": "STOP" if continued else "CONTINUATION",
            }
            if not continued:
                candidate["continuationToken"] = "aG9w"
            return [
                {
                    "candidates": [candidate],
                    "usageMetadata": {"promptTokenCount": input_tokens, "candidatesTokenCount": output_tokens},
                }
            ]
        if continued:
            assert payload["continuation_token"] == "hop"
            assert payload["input"] == capture.requests[0]["input"]
            assert payload["store"] is False
        interaction: dict[str, Any] = {
            "id": f"interaction-{count}",
            "status": "completed" if continued else "requires_continuation",
            "usage": {"total_input_tokens": input_tokens, "total_output_tokens": output_tokens},
        }
        if not continued:
            interaction["continuation_token"] = "hop"
        return [
            {"event_type": "step.start", "index": 0, "step": {"type": "model_output"}},
            {"event_type": "step.delta", "index": 0, "delta": {"type": "text", "text": text}},
            {"event_type": "step.stop", "index": 0},
            {"event_type": "interaction.completed", "interaction": interaction},
        ]

    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(
            api_key="fixture-key", api_mode=api_mode, base_url=server.url, client=AsyncHttpClient()
        )
        events = [
            event async for event in provider.stream_chat((AgentMessage(role="user", content="Continue."),), (), "")
        ]

    assert len(capture.requests) == 2
    assert "".join(event.text for event in events) == "part one part two"
    observed_usage = [event.usage for event in events if event.usage is not None]
    assert observed_usage == [GenAiUsage(input_tokens=11, output_tokens=8)]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("chunk_parts", "replayed_parts"),
    [
        pytest.param(
            [{"text": f"w{index} "} for index in range(1000)],
            [{"text": "".join(f"w{index} " for index in range(1000))}],
            id="plain-text-run",
        ),
        pytest.param(
            [
                {"text": "Look"},
                {"text": "ing "},
                {"text": "plan", "thought": True, "thoughtSignature": "/wA="},
                {"functionCall": {"name": "find_item", "args": {"key": "x"}}},
                {"text": "Do"},
                {"text": ""},
                {"text": "ne."},
            ],
            [
                {"text": "Looking "},
                {"text": "plan", "thought": True, "thoughtSignature": "/wA="},
                {"functionCall": {"name": "find_item", "args": {"key": "x"}}},
                {"text": "Done."},
            ],
            id="signed-thought-and-call-split-runs",
        ),
        pytest.param(
            [{"text": "Weigh"}, {"text": "ing", "thought": True}, {"text": ".", "thought": True}, {"text": "Yes"}],
            [{"text": "Weigh"}, {"text": "ing.", "thought": True}, {"text": "Yes"}],
            id="thought-flag-splits-runs",
        ),
    ],
)
async def test_google_generate_content_coalesces_unsigned_text_parts(
    chunk_parts: list[dict[str, Any]], replayed_parts: list[dict[str, Any]]
) -> None:
    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        chunks: list[dict[str, Any]] = [
            {"candidates": [{"content": {"role": "model", "parts": [part]}}]} for part in chunk_parts
        ]
        chunks[-1]["candidates"][0]["finishReason"] = "STOP"
        return chunks

    capture = _GoogleCapture(reply)
    question = AgentMessage(role="user", content="Find x.")
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(api_key="fixture-key", base_url=server.url, client=AsyncHttpClient())
        events = [event async for event in provider.stream_chat((question,), (), "")]
        state = next(event.provider_metadata for event in events if event.provider_metadata is not None)
        answer = AgentMessage(
            role="assistant",
            content="".join(event.text for event in events if event.event_type == "delta"),
            provider_replay=ProviderReplay(provider_key=provider.replay_key, model=provider.model, state=state),
        )
        follow_up = AgentMessage(role="user", content="Again.")
        async for _ in provider.stream_chat((question, answer, follow_up), (), ""):
            pass

    streamed = [part["text"] for part in chunk_parts if part.get("text")]
    assert [event.text for event in events if event.event_type in ("delta", "thought")] == streamed
    assert len(state["parts"]) == len(replayed_parts)
    assert set(state) == {"parts", "call_ids"}
    assert capture.requests[1]["contents"][1]["role"] == "model"
    assert capture.requests[1]["contents"][1]["parts"] == replayed_parts


@pytest.mark.anyio
async def test_google_ignores_sdk_era_replay_state() -> None:
    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        return [{"candidates": [{"content": {"parts": [{"text": "Ok."}]}, "finishReason": "STOP"}]}]

    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(
            api_key="fixture-key", base_url=server.url, client=AsyncHttpClient(), replay_scope="fixture"
        )
        assert ":rest:" in provider.replay_key
        stale = ProviderReplay(
            provider_key=provider.replay_key.replace(":rest", ""),
            model=provider.model,
            state={"parts": [{"function_call": {"name": "old"}}], "call_ids": {}},
        )
        history = (
            AgentMessage(role="user", content="Hi"),
            AgentMessage(role="assistant", content="Hello.", provider_replay=stale),
            AgentMessage(role="user", content="Again"),
        )
        async for _ in provider.stream_chat(history, (), ""):
            pass
    assert capture.requests[0]["contents"][1] == {"role": "model", "parts": [{"text": "Hello."}]}


@pytest.mark.anyio
@pytest.mark.parametrize("initial_text", ["", "Start "])
async def test_google_interactions_joins_fragmented_text_once(initial_text: str) -> None:
    fragments = [f"w{index} " for index in range(2000)]

    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        step: dict[str, Any] = {"type": "model_output"}
        if initial_text:
            step["content"] = [{"type": "text", "text": initial_text}]
        return [
            {"event_type": "step.start", "index": 0, "step": step},
            *(
                {"event_type": "step.delta", "index": 0, "delta": {"type": "text", "text": fragment}}
                for fragment in fragments
            ),
            {"event_type": "step.stop", "index": 0},
            {"event_type": "interaction.completed", "interaction": {"status": "completed"}},
        ]

    async with WireServer(_GoogleCapture(reply)) as server:
        provider = GoogleGenAIProvider(
            api_key="fixture-key", api_mode="interactions", base_url=server.url, client=AsyncHttpClient()
        )
        events = [event async for event in provider.stream_chat((AgentMessage(role="user", content="Count."),), (), "")]

    complete_text = initial_text + "".join(fragments)
    assert [event.text for event in events if event.event_type == "delta"] == [
        *([initial_text] if initial_text else []),
        *fragments,
    ]
    assert [event.provider_metadata for event in events if event.provider_metadata is not None] == [
        {"steps": [{"type": "model_output", "content": [{"type": "text", "text": complete_text}]}]}
    ]


@pytest.mark.anyio
async def test_google_owned_vertex_auth_and_suppresses_incomplete_calls() -> None:
    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        assert request.header("authorization") == "Bearer fixture-access-token"
        return [
            {
                "candidates": [
                    {
                        "content": {
                            "role": "model",
                            "parts": [{"functionCall": {"name": "find_item", "args": {"key": "x"}}}],
                        },
                        "finishReason": "MAX_TOKENS",
                    }
                ],
                "usageMetadata": {"promptTokenCount": 4, "candidatesTokenCount": 2},
            }
        ]

    def find_item(key: str) -> str:
        return key

    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(
            "gemini-3.8-flash",
            vertexai=True,
            project="fixture-project",
            location="us-central1",
            base_url=server.url,
            token_cache=cast("Any", _FixtureTokenCache()),
        )
        observed: list[ModelDelta] = []
        try:
            with pytest.raises(ValueError, match="did not complete successfully"):
                async for event in provider.stream_chat(
                    (AgentMessage(role="user", content="Find x."),), (Tool(find_item),), ""
                ):
                    observed.append(event)
        finally:
            await provider.aclose()

    assert len(capture.wire) == 1
    assert "/projects/fixture-project/locations/us-central1/" in capture.wire[0].target
    assert all(event.event_type != "tool_call" for event in observed)
    assert observed[-1].finish_reason == "MAX_TOKENS"
    assert observed[-1].usage == GenAiUsage(input_tokens=4, output_tokens=2)


@pytest.mark.anyio
async def test_google_unauthorized_invalidates_token_generation() -> None:
    cache = _FixtureTokenCache()
    async with WireServer(lambda _: WireResponse(status=401, chunks=(b"{}",))) as server:
        provider = GoogleGenAIProvider(
            "gemini-3.8-flash",
            vertexai=True,
            project="fixture-project",
            location="global",
            base_url=server.url,
            client=AsyncHttpClient(),
            token_cache=cast("Any", cache),
        )
        with pytest.raises(ProviderHTTPError):
            async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
                pass
    assert cache.invalidated == [1]
