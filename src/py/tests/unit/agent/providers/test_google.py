"""Unit tests for GoogleGenAIProvider across generateContent and Interactions APIs."""

import asyncio
import base64
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, cast

import msgspec
import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, GcpTokenSnapshot, HttpClientError, ProviderHttpError
from vertebra.agent import Agent, AgentMessage, AgentRuntime, ModelDelta, Tool, TurnRequest
from vertebra.agent.agents import ProviderReplay
from vertebra.agent.core.context import AgentContext
from vertebra.agent.providers import GoogleGenAIProvider
from vertebra.agent.providers.google import _AsyncHopStream
from vertebra.agent.providers.types import BinaryPart, FileUriPart, ModelCapabilities, ServiceTier, TextPart
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.concurrency import TaskGroup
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


@pytest.mark.parametrize("api_mode", ["generate_content", "interactions"])
@pytest.mark.parametrize(
    ("model", "thinking", "selected_model", "level"),
    [
        (None, False, "gemini-4-hydrogen", "LOW"),
        (None, True, "gemini-4-neon", "HIGH"),
        ("gemini-2.5-pro", True, "gemini-2.5-pro", "HIGH"),
        ("gemini-2.5-pro", False, "gemini-2.5-pro", None),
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
                generation_options=GenerationOptions(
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

    opened_event = asyncio.Event()
    release_event = asyncio.Event()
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

    async with TaskGroup() as group:
        group.start_soon(_consumer)
        await opened_event.wait()
        hop.close()
        release_event.set()

    assert len(caught) == 1
    assert "Provider stream is closed" in str(caught[0])
    assert late_stream.closed is True


class _StructuredResult(msgspec.Struct):
    """Structured schema target for GenerationOptions wire serialization tests."""

    answer: str
    score: int


@pytest.mark.parametrize("api_mode", ["generate_content", "interactions"])
@pytest.mark.parametrize(
    ("tier", "expected_wire_tier", "vertexai"),
    [
        ("standard", "STANDARD", False),
        ("flex", "FLEX", False),
        ("priority", "PRIORITY", True),
    ],
)
async def test_google_generation_options_and_service_tier_wire_payloads(
    api_mode: Literal["generate_content", "interactions"],
    tier: ServiceTier,
    expected_wire_tier: str,
    vertexai: bool,
) -> None:
    """Verify GenerationOptions, ServiceTier, Vertex priority header, capabilities, and replay_key."""

    def lookup(key: str) -> str:
        return key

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

    schema = GenerationOptions.schema_from(_StructuredResult)
    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(
            "gemini-2.5-pro",
            api_key=None if vertexai else "test-token-placeholder",
            vertexai=vertexai,
            project="fixture-project" if vertexai else None,
            location="global" if vertexai else None,
            base_url=f"{server.url}/",
            api_mode=api_mode,
            client=AsyncHttpClient(trust_env=False),
            token_cache=cast("Any", _FixtureTokenCache()) if vertexai else None,
            replay_scope="stable",
            temperature=0.7,
            max_tokens=150,
            stop_sequences=("DEFAULT_STOP",),
        )
        assert provider.capabilities == ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=True,
            supports_thinking=True,
            supports_prompt_caching=True,
            supported_service_tiers=(
                ("standard", "flex", "priority", "deferred")
                if api_mode == "interactions"
                else ("standard", "flex", "priority")
            ),
        )
        assert server.url in provider.replay_key
        assert not provider.replay_key.endswith("/")

        context_opts = GenerationOptions(
            temperature=0.4,
            top_p=0.8,
            top_k=24,
            prompt_cache_key="cached-ctx-key",
            tool_choice="required",
        )
        context_metadata: dict[str, Any] = {GENERATION_OPTIONS_CONTEXT_KEY: context_opts}
        context = AgentContext(metadata=context_metadata)
        typed_opts = GenerationOptions(
            temperature=0.0,
            max_tokens=64,
            stop_sequences=(),
            seed=0,
            output_schema=schema,
            prompt_cache_key="cached-typed-key",
            tool_choice="lookup",
            service_tier="standard",
        )
        events = [
            event
            async for event in provider.stream_chat(
                (AgentMessage(role="user", content="Structured."),),
                (Tool(lookup),),
                "Be brief.",
                context=context,
                generation_options=typed_opts,
                service_tier=tier,
            )
        ]

    assert "".join(event.text for event in events if event.event_type == "delta") == "Ok"
    assert context.metadata == {GENERATION_OPTIONS_CONTEXT_KEY: context_opts}
    assert provider._generation_defaults.temperature == 0.7
    assert provider._generation_defaults.stop_sequences == ("DEFAULT_STOP",)

    sent_payload = capture.requests[0]
    sent_wire = capture.wire[0]
    if vertexai and tier == "priority":
        assert sent_wire.header("x-vertex-ai-llm-shared-request-type") == "priority"
    else:
        assert sent_wire.header("x-vertex-ai-llm-shared-request-type") is None

    if api_mode == "generate_content":
        assert sent_payload["generationConfig"] == {
            "temperature": 0.0,
            "maxOutputTokens": 64,
            "topP": 0.8,
            "topK": 24,
            "seed": 0,
            "responseMimeType": "application/json",
            "responseJsonSchema": schema,
        }
        assert sent_payload["toolConfig"] == {
            "functionCallingConfig": {"mode": "ANY", "allowedFunctionNames": ["lookup"]}
        }
        assert sent_payload["cachedContent"] == "cached-typed-key"
        assert sent_payload["serviceTier"] == expected_wire_tier
    else:
        assert sent_payload["generation_config"] == {
            "temperature": 0.0,
            "max_output_tokens": 64,
            "top_p": 0.8,
            "top_k": 24,
            "seed": 0,
        }
        assert sent_payload["response_format"] == schema
        assert sent_payload["response_mime_type"] == "application/json"
        assert sent_payload["cached_content"] == "cached-typed-key"
        assert sent_payload["service_tier"] == tier


@pytest.mark.parametrize(
    ("terminal_status", "expect_error"),
    [
        ("completed", False),
        ("requires_action", False),
        ("failed", True),
        ("cancelled", True),
        ("incomplete", True),
    ],
)
async def test_google_interactions_deferred_polling_backoff_and_errors(
    monkeypatch: pytest.MonkeyPatch,
    terminal_status: str,
    expect_error: bool,
) -> None:
    """Verify deferred Interactions POST, capped 5s->30s polling, 401 refresh, tool calls, and errors."""
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    with pytest.raises(ValueError, match="deferred_poll_initial_s"):
        GoogleGenAIProvider(api_key="test-token-placeholder", deferred_poll_initial_s=0.0)
    with pytest.raises(ValueError, match="greater than or equal"):
        GoogleGenAIProvider(api_key="test-token-placeholder", deferred_poll_initial_s=10.0, deferred_poll_max_s=5.0)

    cache = _RotatingTokenCache(("test-token-placeholder-1", "test-token-placeholder-2", "test-token-placeholder-3"))
    seen_requests: list[tuple[str, str, str | None, str | None]] = []
    seen_post_bodies: list[dict[str, Any]] = []
    poll_count = 0

    def handler(request: WireRequest) -> WireResponse:
        nonlocal poll_count
        seen_requests.append(
            (request.method, request.target, request.header("accept"), request.header("authorization"))
        )
        if request.method == "POST":
            seen_post_bodies.append(decode_json(request.body))
            return WireResponse(
                status=200, chunks=(encode_json({"id": "int-deferred-1", "status": "in_progress"}).encode(),)
            )
        poll_count += 1
        if poll_count == 2:
            return WireResponse(status=401, chunks=(b"{}",))
        if poll_count < 6:
            return WireResponse(
                status=200, chunks=(encode_json({"id": "int-deferred-1", "status": "in_progress"}).encode(),)
            )
        steps: list[dict[str, Any]] = [
            {"type": "thought", "summary": [{"type": "text", "text": "Thinking."}]},
            {"type": "model_output", "content": [{"type": "text", "text": "Done."}]},
        ]
        if terminal_status == "requires_action":
            steps.append({"type": "function_call", "id": "call-def-1", "name": "lookup", "arguments": {"key": "z"}})
        payload = {
            "id": "int-deferred-1",
            "status": terminal_status,
            "model": "gemini-4-hydrogen-resolved",
            "steps": steps,
            "usage": {
                "total_input_tokens": 12,
                "total_output_tokens": 7,
                "total_thought_tokens": 2,
                "total_cached_tokens": 3,
            },
        }
        return WireResponse(status=200, chunks=(encode_json(payload).encode(),))

    async with WireServer(handler) as server:
        gc_provider = GoogleGenAIProvider(
            api_key="test-token-placeholder",
            api_mode="generate_content",
            base_url=server.url,
            client=AsyncHttpClient(trust_env=False),
        )
        with pytest.raises(ValueError, match="deferred"):
            async for _ in gc_provider.stream_chat(
                (AgentMessage(role="user", content="No deferred"),), (), "", service_tier="deferred"
            ):
                pass

        provider = GoogleGenAIProvider(
            "gemini-4-hydrogen",
            vertexai=True,
            project="fixture-project",
            location="global",
            api_mode="interactions",
            base_url=server.url,
            client=AsyncHttpClient(trust_env=False),
            token_cache=cast("Any", cache),
        )
        if expect_error:
            with pytest.raises(ValueError, match=terminal_status):
                async for _ in provider.stream_chat_batches(
                    (AgentMessage(role="user", content="Run deferred."),), (), "", service_tier="deferred"
                ):
                    pass
            return
        batches = [
            batch
            async for batch in provider.stream_chat_batches(
                (AgentMessage(role="user", content="Run deferred."),), (), "", service_tier="deferred"
            )
        ]

    assert sleeps == [5.0, 10.0, 20.0, 30.0, 30.0]
    assert len(seen_post_bodies) == 1
    assert seen_post_bodies[0]["stream"] is False
    assert seen_post_bodies[0]["store"] is True
    assert seen_post_bodies[0]["background"] is True
    assert seen_post_bodies[0]["service_tier"] == "deferred"
    assert all(accept != "text/event-stream" for _, _, accept, _ in seen_requests)
    assert seen_requests[0][:2] == ("POST", "/v1beta1/projects/fixture-project/locations/global/interactions")
    assert all(
        method == "GET" and target == "/v1beta1/projects/fixture-project/locations/global/interactions/int-deferred-1"
        for method, target, _, _ in seen_requests[1:]
    )
    assert cache.invalidated == [1]
    assert seen_requests[2][3] == "Bearer test-token-placeholder-1"
    assert seen_requests[3][3] == "Bearer test-token-placeholder-2"

    flat = [delta for batch in batches for delta in batch]
    assert flat[0].raw_started is True
    assert [(delta.event_type, delta.text) for delta in flat if delta.event_type in ("thought", "delta")] == [
        ("thought", "Thinking."),
        ("delta", "Done."),
    ]
    usage_delta = next(delta for delta in flat if delta.usage is not None)
    assert usage_delta.usage == GenAiUsage(input_tokens=12, output_tokens=7, thought_tokens=2, cached_input_tokens=3)
    assert usage_delta.response_model == "gemini-4-hydrogen-resolved"
    assert usage_delta.finish_reason == terminal_status
    calls = [delta for delta in flat if delta.event_type == "tool_call"]
    if terminal_status == "requires_action":
        assert [(c.call_id, c.tool_name, c.arguments) for c in calls] == [("call-def-1", "lookup", {"key": "z"})]
    else:
        assert calls == []


@pytest.mark.parametrize("api_mode", ["generate_content", "interactions"])
async def test_google_multimodal_content_parts_encoding(
    api_mode: Literal["generate_content", "interactions"],
) -> None:
    """Encode TextPart, BinaryPart, and FileUriPart into exact wire blocks for both Google APIs."""

    def reply(request: WireRequest, payload: dict[str, Any], count: int) -> list[dict[str, Any]]:
        if api_mode == "generate_content":
            return [
                {"candidates": [{"content": {"role": "model", "parts": [{"text": "Seen."}]}, "finishReason": "STOP"}]}
            ]
        return [
            {
                "event_type": "interaction.completed",
                "interaction": {
                    "status": "completed",
                    "steps": [{"type": "model_output", "content": [{"type": "text", "text": "Seen."}]}],
                },
            }
        ]

    raw_image = b"\x89PNG\r\n"
    raw_audio = b"ID3audio"
    raw_pdf = b"%PDF-1.7"
    expected_image_b64 = base64.b64encode(raw_image).decode("ascii")
    expected_audio_b64 = base64.b64encode(raw_audio).decode("ascii")
    expected_pdf_b64 = base64.b64encode(raw_pdf).decode("ascii")

    message = AgentMessage(
        role="user",
        content=(
            TextPart(text="Inspect these:"),
            BinaryPart(data=raw_image, mime_type="image/png"),
            BinaryPart(data=raw_audio, mime_type="audio/mpeg"),
            BinaryPart(data=raw_pdf, mime_type="application/pdf"),
            FileUriPart(uri="https://example.invalid/clip.mp4", mime_type="video/mp4"),
            FileUriPart(uri="https://example.invalid/notes.bin"),
        ),
    )

    capture = _GoogleCapture(reply)
    async with WireServer(capture) as server:
        provider = GoogleGenAIProvider(
            api_key="test-token-placeholder",
            api_mode=api_mode,
            base_url=server.url,
            client=AsyncHttpClient(trust_env=False),
        )
        events = [event async for event in provider.stream_chat((message,), (), "")]

    assert "".join(event.text for event in events if event.event_type == "delta") == "Seen."
    if api_mode == "generate_content":
        assert capture.requests[0]["contents"] == [
            {
                "role": "user",
                "parts": [
                    {"text": "Inspect these:"},
                    {"inlineData": {"mimeType": "image/png", "data": expected_image_b64}},
                    {"inlineData": {"mimeType": "audio/mpeg", "data": expected_audio_b64}},
                    {"inlineData": {"mimeType": "application/pdf", "data": expected_pdf_b64}},
                    {"fileData": {"fileUri": "https://example.invalid/clip.mp4", "mimeType": "video/mp4"}},
                    {"fileData": {"fileUri": "https://example.invalid/notes.bin"}},
                ],
            }
        ]
    else:
        assert capture.requests[0]["input"] == [
            {
                "type": "user_input",
                "content": [
                    {"type": "text", "text": "Inspect these:"},
                    {"type": "image", "mime_type": "image/png", "data": expected_image_b64},
                    {"type": "audio", "mime_type": "audio/mpeg", "data": expected_audio_b64},
                    {"type": "document", "mime_type": "application/pdf", "data": expected_pdf_b64},
                    {"type": "video", "uri": "https://example.invalid/clip.mp4", "mime_type": "video/mp4"},
                    {"type": "document", "uri": "https://example.invalid/notes.bin"},
                ],
            }
        ]


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"vertexai": True, "project": "bad%2fproj", "location": "global"}, "project"),
        ({"vertexai": True, "project": "ok-proj", "location": "us:central1"}, "location"),
    ],
)
async def test_google_provider_validates_resource_segments_and_ambient_credentials(
    monkeypatch: pytest.MonkeyPatch,
    kwargs: dict[str, Any],
    match: str,
) -> None:
    """GoogleGenAIProvider validates project/location/interaction_id and blocks ambient keys on non-Google hosts."""
    with pytest.raises(ValueError, match=match):
        GoogleGenAIProvider(**kwargs)

    monkeypatch.setenv("GOOGLE_API_KEY", "test-token-placeholder-ambient")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)

    seen_headers: list[tuple[str | None, str | None]] = []

    def handler(req: WireRequest) -> WireResponse:
        seen_headers.append((req.header("x-goog-api-key"), req.header("authorization")))
        return WireResponse(
            status=200,
            chunks=(encode_json({"id": "../bad-id", "status": "in_progress"}).encode(),),
        )

    client = AsyncHttpClient(trust_env=False)
    try:
        async with WireServer(handler) as server:
            ambient_provider = GoogleGenAIProvider(
                "gemini-2.5-pro",
                base_url=server.url,
                client=client,
            )
            with pytest.raises(ValueError, match="api_key"):
                async for _ in ambient_provider.stream_chat((AgentMessage(role="user", content="hi"),), (), ""):
                    pass
            assert seen_headers == []

            explicit_provider = GoogleGenAIProvider(
                "gemini-4-hydrogen",
                api_key="test-token-placeholder",
                api_mode="interactions",
                base_url=server.url,
                client=client,
            )
            with pytest.raises(ValueError, match="interaction_id"):
                async for _ in explicit_provider.stream_chat_batches(
                    (AgentMessage(role="user", content="hi"),), (), "", service_tier="deferred"
                ):
                    pass
    finally:
        client.close()


async def test_t08_google_hop_bounds_safety_settings_memo_and_tool_ids() -> None:
    """Bound Google continuations and deferred polls, validate safety_settings, memoize history with native_id."""
    from vertebra.agent.agents import ProviderReplay
    from vertebra.agent.core.schema import ToolResult
    from vertebra.utils.serializers import decode_json

    with pytest.raises(ValueError, match="interactions"):
        GoogleGenAIProvider(
            "gemini-2.5-pro",
            api_key="k",
            api_mode="interactions",
            safety_settings=[{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_LOW_AND_ABOVE"}],
        )
    with pytest.raises(ValueError, match="Duplicate"):
        GoogleGenAIProvider(
            "gemini-2.5-pro",
            api_key="k",
            safety_settings=[
                {"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_LOW_AND_ABOVE"},
                {"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_NONE"},
            ],
        )

    class _FakeResponse:
        def __init__(self, status: int, content: bytes) -> None:
            self.status = status
            self.content = content

    class _FakeSummary:
        def __init__(self, *, token: str | None = None) -> None:
            self.usage = (2, 1, 0, 0, None)
            self.cost_usd = None
            self.complete = True
            self.finish_reason = "STOP"
            self.response_model = "gemini-2.5-pro"
            self.tool_calls: list[Any] = []
            self.replay = None
            self.continuation_token = token

    class _FakeBatch:
        def __init__(self, text: str, token: str | None = None) -> None:
            self.deltas = [("delta", text)]
            self.first = True
            self.summary = _FakeSummary(token=token)

    class _FakeStream:
        def __init__(self, batch: _FakeBatch) -> None:
            self._batch = batch
            self.closed = False

        async def next_batch(self) -> _FakeBatch:
            return self._batch

        def close(self) -> None:
            self.closed = True

    class _CapturingClient:
        def __init__(
            self, streams: list[_FakeStream] | None = None, responses: list[_FakeResponse] | None = None
        ) -> None:
            self.streams = list(streams or [])
            self.responses = list(responses or [])
            self.stream_calls: list[dict[str, Any]] = []
            self.req_calls: list[dict[str, Any]] = []

        def provider_stream(self, url: str, **kwargs: Any) -> _FakeStream:
            self.stream_calls.append({"url": url, **kwargs})
            return self.streams.pop(0)

        async def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            self.req_calls.append({"method": method, "url": url, **kwargs})
            return self.responses.pop(0)

        def close(self) -> None:
            pass

    safety_input = [{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_LOW_AND_ABOVE"}]
    gc_client = _CapturingClient(
        streams=[
            _FakeStream(_FakeBatch("hop1", token="tok-2")),
            _FakeStream(_FakeBatch("hop2")),
            _FakeStream(_FakeBatch("second-turn")),
        ]
    )
    provider = GoogleGenAIProvider(
        "gemini-2.5-pro",
        api_key="test-key",
        client=gc_client,  # type: ignore[arg-type]
        safety_settings=safety_input,
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=7.0,
        max_hops=2,
    )
    safety_input[0]["threshold"] = "MUTATED"

    with pytest.raises(ValueError, match="tool_call_id"):
        _ = [
            b
            async for b in provider.stream_chat_batches(
                (AgentMessage(role="tool", tool_call_id=" ", content="x"),), (), ""
            )
        ]
    assert gc_client.stream_calls == []

    asst_replay_a = AgentMessage(
        role="assistant",
        content="",
        provider_replay=ProviderReplay(
            provider_key=provider.replay_key,
            model=provider.model,
            state={"parts": [{"functionCall": {"name": "lookup", "args": {}}}], "call_ids": {"c1": "native-A"}},
        ),
    )
    asst_replay_b = AgentMessage(
        role="assistant",
        content="",
        provider_replay=ProviderReplay(
            provider_key=provider.replay_key,
            model=provider.model,
            state={"parts": [{"functionCall": {"name": "lookup", "args": {}}}], "call_ids": {"c1": "native-B"}},
        ),
    )
    shared_tool_msg = AgentMessage(
        role="tool",
        tool_call_id="c1",
        tool_result=ToolResult(call_id="c1", name="lookup", output={"ok": True}),
    )
    batches = [
        b
        async for b in provider.stream_chat_batches(
            (AgentMessage(role="user", content="hi"), asst_replay_a, shared_tool_msg), (), ""
        )
    ]
    assert [d.text for b in batches for d in b if d.event_type == "delta"] == ["hop1", "hop2"]
    body_a = decode_json(gc_client.stream_calls[0]["body"])
    assert body_a["safetySettings"] == [{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_LOW_AND_ABOVE"}]
    assert body_a["contents"][2]["parts"][0]["functionResponse"]["id"] == "native-A"
    assert gc_client.stream_calls[0]["max_frame_bytes"] == 4096

    _ = [
        b
        async for b in provider.stream_chat_batches(
            (AgentMessage(role="user", content="hi"), asst_replay_b, shared_tool_msg), (), ""
        )
    ]
    body_b = decode_json(gc_client.stream_calls[2]["body"])
    assert body_b["contents"][2]["parts"][0]["functionResponse"]["id"] == "native-B"

    deferred_client = _CapturingClient(
        responses=[
            _FakeResponse(200, b'{"id":"int-1","status":"in_progress"}'),
            _FakeResponse(200, b'{"id":"int-1","status":"in_progress"}'),
        ]
    )
    deferred_provider = GoogleGenAIProvider(
        "gemini-2.5-pro",
        api_key="test-key",
        api_mode="interactions",
        client=deferred_client,  # type: ignore[arg-type]
        deferred_poll_initial_s=0.001,
        deferred_poll_max_s=0.002,
        max_hops=2,
    )
    with pytest.raises(ValueError, match="max_hops=2"):
        _ = [
            b
            async for b in deferred_provider.stream_chat_batches(
                (AgentMessage(role="user", content="hi"),), (), "", service_tier="deferred"
            )
        ]
    assert len(deferred_client.req_calls) == 2
