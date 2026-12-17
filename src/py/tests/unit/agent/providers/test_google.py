"""Unit tests for GoogleGenAIProvider across generateContent and Interactions APIs."""

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, cast

import anyio
import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, GcpTokenSnapshot, HttpClientError, ProviderHttpError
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
from vertebra.agent.core.context import AgentContext
from vertebra.agent.providers.google import _AsyncHopStream
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions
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
        ("gemini-2.5-pro", True, "gemini-2.5-pro", "HIGH"),
        ("custom-model", False, "custom-model", None),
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
                    assert event.event_type != "tool_call"
                    observed.append(event)
        finally:
            await provider.aclose()

    assert len(capture.wire) == 1
    assert "/projects/fixture-project/locations/us-central1/" in capture.wire[0].target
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
        with pytest.raises(ProviderHttpError):
            async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
                pass
    assert cache.invalidated == [1]


def test_google_replay_key_incorporates_base_url() -> None:
    first = GoogleGenAIProvider(api_key="test-token-placeholder", base_url="https://one.example.invalid/")
    second = GoogleGenAIProvider(api_key="test-token-placeholder", base_url="https://two.example.invalid")
    assert first.replay_key != second.replay_key
    assert "https://one.example.invalid" in first.replay_key
    assert "https://two.example.invalid" in second.replay_key


class _RotatingTokenCache:
    """Async token cache double advancing token generation on invalidation."""

    def __init__(self, tokens: Sequence[str]) -> None:
        self._tokens = list(tokens)
        self.generation = 1
        self.invalidated: list[int] = []

    async def get_token(self) -> GcpTokenSnapshot:
        index = min(self.generation - 1, len(self._tokens) - 1)
        return GcpTokenSnapshot(
            access_token=self._tokens[index],
            expires_at_unix_ms=2**62,
            generation=self.generation,
            quota_project_id=None,
        )

    def invalidate(self, generation: int) -> None:
        self.invalidated.append(generation)
        if generation == self.generation:
            self.generation += 1


@pytest.mark.anyio
@pytest.mark.parametrize("double_401", [False, True], ids=["retry-succeeds", "double-401-raises"])
async def test_google_retries_once_on_401_and_refreshes_next_hop_auth(double_401: bool) -> None:
    cache = _RotatingTokenCache(("test-token-placeholder-1", "test-token-placeholder-2", "test-token-placeholder-3"))
    seen_auth: list[str | None] = []

    def handler(request: WireRequest) -> WireResponse:
        seen_auth.append(request.header("authorization"))
        attempt = len(seen_auth)
        if attempt == 1 or (double_401 and attempt == 2):
            return WireResponse(status=401, chunks=(b"{}",))
        if attempt == 2:
            cache.invalidate(cache.generation)
            return _gemini_sse(
                [
                    {
                        "candidates": [
                            {
                                "content": {"role": "model", "parts": [{"text": "part one "}]},
                                "finishReason": "CONTINUATION",
                                "continuationToken": "hop-1",
                            }
                        ],
                        "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2},
                    }
                ]
            )
        return _gemini_sse(
            [
                {
                    "candidates": [
                        {"content": {"role": "model", "parts": [{"text": "part two"}]}, "finishReason": "STOP"}
                    ],
                    "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 4},
                }
            ]
        )

    async with WireServer(handler) as server:
        provider = GoogleGenAIProvider(
            "gemini-3.8-flash",
            vertexai=True,
            project="fixture-project",
            location="global",
            base_url=server.url,
            client=AsyncHttpClient(trust_env=False),
            token_cache=cast("Any", cache),
        )
        if double_401:
            with pytest.raises(ProviderHttpError):
                async for _ in provider.stream_chat((AgentMessage(role="user", content="Go."),), (), ""):
                    pass
            assert cache.invalidated == [1]
            assert seen_auth == ["Bearer test-token-placeholder-1", "Bearer test-token-placeholder-2"]
            return
        events = [event async for event in provider.stream_chat((AgentMessage(role="user", content="Go."),), (), "")]

    assert cache.invalidated == [1, 2]
    assert seen_auth == [
        "Bearer test-token-placeholder-1",
        "Bearer test-token-placeholder-2",
        "Bearer test-token-placeholder-3",
    ]
    assert "".join(event.text for event in events) == "part one part two"


@pytest.mark.anyio
async def test_google_401_after_started_stream_does_not_retry() -> None:
    cache = _RotatingTokenCache(("test-token-placeholder-1", "test-token-placeholder-2"))
    seen_auth: list[str | None] = []

    def handler(request: WireRequest) -> WireResponse:
        seen_auth.append(request.header("authorization"))
        if len(seen_auth) == 1:
            return _gemini_sse(
                [
                    {
                        "candidates": [
                            {
                                "content": {"role": "model", "parts": [{"text": "partial "}]},
                                "finishReason": "CONTINUATION",
                                "continuationToken": "hop-1",
                            }
                        ]
                    }
                ]
            )
        return WireResponse(status=401, chunks=(b"{}",))

    async with WireServer(handler) as server:
        provider = GoogleGenAIProvider(
            "gemini-3.8-flash",
            vertexai=True,
            project="fixture-project",
            location="global",
            base_url=server.url,
            client=AsyncHttpClient(trust_env=False),
            token_cache=cast("Any", cache),
        )
        emitted = ""
        with pytest.raises(ProviderHttpError):
            async for event in provider.stream_chat((AgentMessage(role="user", content="Go."),), (), ""):
                emitted += event.text

    assert emitted == "partial "
    assert seen_auth == ["Bearer test-token-placeholder-1", "Bearer test-token-placeholder-1"]
    assert cache.invalidated == [1]


@pytest.mark.anyio
@pytest.mark.parametrize("api_mode", ["generate_content", "interactions"])
async def test_google_generation_options_override_defaults(
    api_mode: Literal["generate_content", "interactions"],
) -> None:
    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        if api_mode == "generate_content":
            return [{"candidates": [{"content": {"role": "model", "parts": [{"text": "Ok"}]}, "finishReason": "STOP"}]}]
        return [
            {
                "event_type": "interaction.completed",
                "interaction": {
                    "status": "completed",
                    "steps": [{"type": "model_output", "content": [{"type": "text", "text": "Ok"}]}],
                },
            }
        ]

    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(
            "gemini-2.5-pro",
            api_key="test-token-placeholder",
            api_mode=api_mode,
            thinking=True,
            base_url=server.url,
            client=AsyncHttpClient(trust_env=False),
            temperature=0.8,
            max_tokens=200,
            top_p=0.95,
            top_k=30,
            stop_sequences=("HALT",),
        )
        runtime = AgentRuntime(agent=Agent(name="test"), model_provider=provider)
        await runtime.run_turn(TurnRequest(prompt="Default."))
        await runtime.run_turn(
            TurnRequest(
                prompt="Override.",
                generation=GenerationOptions(
                    temperature=0.1,
                    max_tokens=64,
                    top_p=0.5,
                    top_k=12,
                    stop_sequences=("DONE", "STOP"),
                ),
            )
        )
        context = AgentContext(metadata={GENERATION_OPTIONS_CONTEXT_KEY: GenerationOptions(temperature=0.3)})
        async for _ in provider.stream_chat((AgentMessage(role="user", content="Context."),), (), "", context=context):
            pass

    if api_mode == "generate_content":
        assert capture.requests[0]["generationConfig"] == {
            "thinkingConfig": {"thinkingLevel": "HIGH"},
            "temperature": 0.8,
            "maxOutputTokens": 200,
            "topP": 0.95,
            "topK": 30,
            "stopSequences": ["HALT"],
        }
        assert capture.requests[1]["generationConfig"] == {
            "thinkingConfig": {"thinkingLevel": "HIGH"},
            "temperature": 0.1,
            "maxOutputTokens": 64,
            "topP": 0.5,
            "topK": 12,
            "stopSequences": ["DONE", "STOP"],
        }
        assert capture.requests[2]["generationConfig"]["temperature"] == 0.3
        assert capture.requests[2]["generationConfig"]["maxOutputTokens"] == 200
    else:
        assert capture.requests[0]["generation_config"] == {
            "thinking_level": "high",
            "temperature": 0.8,
            "max_output_tokens": 200,
            "top_p": 0.95,
            "top_k": 30,
            "stop_sequences": ["HALT"],
        }
        assert capture.requests[1]["generation_config"] == {
            "thinking_level": "high",
            "temperature": 0.1,
            "max_output_tokens": 64,
            "top_p": 0.5,
            "top_k": 12,
            "stop_sequences": ["DONE", "STOP"],
        }
        assert capture.requests[2]["generation_config"]["temperature"] == 0.3
        assert capture.requests[2]["generation_config"]["max_output_tokens"] == 200


@pytest.mark.anyio
async def test_async_hop_stream_closes_opened_stream_if_closed_before_or_during_open() -> None:
    """_AsyncHopStream closes any late-opened stream when closed before or during _opener()."""

    class _FakeStream:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

        async def next_batch(self) -> Any:
            raise AssertionError("should not be called")

    pre_closed_opener_calls = 0

    async def _never_called() -> Any:
        nonlocal pre_closed_opener_calls
        pre_closed_opener_calls += 1
        return _FakeStream()

    pre_closed = _AsyncHopStream(_never_called)
    pre_closed.close()
    with pytest.raises(HttpClientError, match="Provider stream is closed"):
        await pre_closed.next_batch()
    assert pre_closed_opener_calls == 0

    opened_event = anyio.Event()
    release_event = anyio.Event()
    late_stream = _FakeStream()

    async def _slow_opener() -> Any:
        opened_event.set()
        await release_event.wait()
        return late_stream

    hop = _AsyncHopStream(_slow_opener)
    caught: list[HttpClientError] = []

    async def _consumer() -> None:
        try:
            await hop.next_batch()
        except HttpClientError as exc:
            caught.append(exc)

    async with anyio.create_task_group() as group:
        group.start_soon(_consumer)
        await opened_event.wait()
        hop.close()
        release_event.set()

    assert len(caught) == 1
    assert "Provider stream is closed" in str(caught[0])
    assert late_stream.closed is True
