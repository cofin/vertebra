"""Unit and integration tests for AgentRuntime, PlanTree, Workflow, and AgentPlugin.

Tests cover:
- Multi-turn tool loops, specialist AgentGroup transfers, and ConfirmationGate pausing.
- PlanTree hierarchical task planning, checkpoint serialization, and workflow compilation.
- Workflow DAG execution waves, cycle detection, conditional skips, and LiveState HLC deltas.
- All 5 AgentSessionStore persistence backends (Memory, Cache, SQLSpec, Alchemy, ObjectStore).
- AgentChatController SSE streaming, synchronous turns, queued replay, and owner isolation.
- Dual-host mounting of AgentPlugin on native Vertebra and Litestar.
"""

import asyncio
import dataclasses
import sqlite3
import sys
import threading
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import anyio
import msgspec
import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from tests.unit.agent._sse import python_stream
from vertebra._vertebra import AsyncHttpClient, GcpTokenSnapshot, ProviderHTTPError
from vertebra.agent import (
    A2AConfig,
    Agent,
    AgentCard,
    AgentChatController,
    AgentContext,
    AgentGroup,
    AgentMessage,
    AgentPlugin,
    AgentPluginConfig,
    AgentRuntime,
    AgentStreamFrame,
    AlchemySessionStore,
    CacheSessionStore,
    CallerIdentity,
    ChatRequest,
    ConfirmationDecisionRequest,
    ConfirmationGate,
    GoogleGenAIProvider,
    MemorySessionStore,
    ModelDelta,
    ObjectStoreSessionStore,
    PermissionDeniedError,
    PlanNode,
    PlanTree,
    SessionNotFoundError,
    SQLSpecSessionStore,
    Tool,
    ToolArgumentError,
    TurnBudget,
    TurnRequest,
    Workflow,
    WorkflowCheckpoint,
    WorkflowContext,
    WorkflowEngine,
    WorkflowLiveState,
    WorkflowStep,
    agent_turn_channel,
    build_tools,
)
from vertebra.agent.agents import ProviderReplay
from vertebra.agent.confirmation import ConfirmationCapacityError
from vertebra.agent.core.schema import ToolAnnotations, ToolSpec
from vertebra.agent.mcp import MCPConfig
from vertebra.agent.mcp.controllers import SkillController
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.mcp.webmcp import build_webmcp_manifest
from vertebra.agent.runtime import ModelProvider, RetryPolicy
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.db.driver import DatabaseError
from vertebra.framework._app import Vertebra
from vertebra.framework.live import LiveStateRoom
from vertebra.framework.stores import KeyValueStore
from vertebra.telemetry.genai import GenAiUsage
from vertebra.typing import ToolPolicyError, VertebraError
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes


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
                token_cache=cast(Any, _FixtureTokenCache()),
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
            token_cache=cast(Any, _FixtureTokenCache()),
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
            token_cache=cast(Any, cache),
        )
        with pytest.raises(ProviderHTTPError):
            async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
                pass
    assert cache.invalidated == [1]


class DummyMockModel(ModelProvider):
    """Deterministic scriptable model provider for testing turns and streaming."""

    def __init__(self, responses: Sequence[ModelDelta | list[ModelDelta]]) -> None:
        self.responses: list[ModelDelta | list[ModelDelta]] = list(responses)
        self.call_count: int = 0

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str = "",
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Yield scripted delta responses sequentially."""
        if not self.responses:
            yield ModelDelta(event_type="delta", text="Default response")
            return

        idx = min(self.call_count, len(self.responses) - 1)
        self.call_count += 1
        item = self.responses[idx]

        if isinstance(item, list):
            for delta in item:
                yield delta
        else:
            yield item


@pytest.mark.anyio
async def test_agent_runtime_tool_calling_and_budget() -> None:
    """Verify multi-turn tool calling loop and TurnBudget enforcement."""
    call_log: list[str] = []

    async def calculate_area(length: int, width: int) -> int:
        call_log.append(f"calc:{length}x{width}")
        return length * width

    calc_tool = Tool(
        name="calc_area",
        description="Compute rectangular area",
        fn=calculate_area,
        input_schema={"type": "object", "properties": {"length": {"type": "integer"}, "width": {"type": "integer"}}},
    )

    agent = Agent(
        name="MathAgent",
        description="Handles geometry calculations",
        tools=(calc_tool,),
    )

    deltas_step1 = [
        ModelDelta(
            event_type="tool_call",
            tool_name="calc_area",
            call_id="call_1",
            arguments={"length": 4, "width": 5},
        )
    ]
    deltas_step2 = [
        ModelDelta(
            event_type="delta",
            text="The area is 20 square units.",
            usage=GenAiUsage(input_tokens=15, output_tokens=10),
        )
    ]

    mock_model = DummyMockModel([deltas_step1, deltas_step2])
    runtime = AgentRuntime(model_provider=mock_model, default_agent=agent)

    req = TurnRequest(session_id="test_sess_1", message="What is the area of a 4x5 rectangle?")
    resp = await runtime.run_turn(req)

    assert resp.response == "The area is 20 square units."
    assert call_log == ["calc:4x5"]
    assert resp.agent_name == "MathAgent"
    assert resp.usage is not None and resp.usage.input_tokens > 0
    spans = {span.name: span for span in runtime.telemetry.span_exporter.get_spans()}
    assert spans["gen_ai.tool.calc_area"].parent_span_id == spans["gen_ai.agent.turn"].span_id
    assert spans["gen_ai.tool.calc_area"].attributes["gen_ai.tool.call.id"] == "call_1"


@pytest.mark.anyio
async def test_agent_group_specialist_transfer() -> None:
    """Verify specialist agent delegation via synthesized transfer_to_agent tool."""
    agent_triage = Agent(name="TriageAgent", description="Triages customer requests")
    agent_billing = Agent(name="BillingAgent", description="Handles invoices and refunds")

    group = AgentGroup(
        name="SupportTeam",
        agents=(agent_triage, agent_billing),
        default_agent_name="TriageAgent",
    )

    triage_tools = group.get_agent_tools("TriageAgent")
    assert any(t.name == "transfer_to_agent" for t in triage_tools)

    step1 = [
        ModelDelta(
            event_type="tool_call",
            tool_name="transfer_to_agent",
            call_id="call_transfer",
            arguments={"target_agent": "BillingAgent"},
        )
    ]
    step2 = [ModelDelta(event_type="delta", text="Hello from BillingAgent, I can help with invoices.")]

    mock_model = DummyMockModel([step1, step2])
    runtime = AgentRuntime(model_provider=mock_model, agent_group=group)

    resp = await runtime.run_turn(TurnRequest(session_id="sess_transfer", message="I need a refund"))
    assert resp.agent_name == "BillingAgent"
    assert "BillingAgent" in resp.response

    stream_model = DummyMockModel([step1, step2])
    stream_runtime = AgentRuntime(model_provider=stream_model, agent_group=group)
    frames = [
        frame
        async for frame in stream_runtime.stream_turn(
            TurnRequest(session_id="sess_transfer_stream", message="I need a refund")
        )
    ]
    assert any(frame.event_type == "agent_transfer" and frame.agent_name == "BillingAgent" for frame in frames)
    assert any(frame.event_type == "delta" and "BillingAgent" in frame.text for frame in frames)
    assert frames[-1].event_type == "done"
    assert frames[-1].agent_name == "BillingAgent"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("replay_tool", "replay_args"),
    [
        ("drop_db", {"db_name": "production"}),
        ("purge_audit_log", {"db_name": "staging"}),
    ],
    ids=["mutated-arguments", "different-tool"],
)
async def test_agent_runtime_confirmation_binds_tool_and_arguments(
    replay_tool: str,
    replay_args: dict[str, Any],
) -> None:
    """Verify run_turn and stream_turn reject approved tokens replayed for another tool or mutated arguments."""
    gate = ConfirmationGate()
    executed: list[tuple[str, str]] = []

    async def drop_db(db_name: str) -> str:
        executed.append(("drop_db", db_name))
        return f"dropped:{db_name}"

    async def purge_audit_log(db_name: str) -> str:
        executed.append(("purge_audit_log", db_name))
        return f"purged:{db_name}"

    agent = Agent(
        name="AdminAgent",
        tools=(
            Tool(name="drop_db", description="Drop database", fn=drop_db, requires_confirmation=True),
            Tool(
                name="purge_audit_log",
                description="Purge audit log",
                fn=purge_audit_log,
                requires_confirmation=True,
            ),
        ),
    )
    approved_ticket = gate.request_confirmation("drop_db", "call_initial", {"db_name": "staging"})
    assert gate.approve(approved_ticket.token) is True

    replay_step = [
        ModelDelta(
            event_type="tool_call",
            tool_name=replay_tool,
            call_id="call_replay",
            arguments=replay_args,
        )
    ]
    runtime = AgentRuntime(model_provider=DummyMockModel([replay_step]), default_agent=agent, confirmation_gate=gate)
    resp = await runtime.run_turn(
        TurnRequest(session_id="sess_bind", message="Run operation", confirmation_token=approved_ticket.token)
    )
    assert resp.status == "confirmation_required"
    assert resp.confirmation_token is not None
    assert resp.confirmation_token != approved_ticket.token
    assert executed == []

    stream_runtime = AgentRuntime(
        model_provider=DummyMockModel([replay_step]),
        default_agent=agent,
        confirmation_gate=gate,
    )
    frames = [
        frame
        async for frame in stream_runtime.stream_turn(
            TurnRequest(
                session_id="sess_bind_stream", message="Run operation", confirmation_token=approved_ticket.token
            )
        )
    ]
    assert frames[-1].event_type == "confirmation_required"
    assert frames[-1].tool_name == replay_tool
    assert executed == []


@pytest.mark.anyio
@pytest.mark.parametrize("streaming", [False, True])
async def test_multi_call_step_preserves_approved_ticket_when_sibling_call_blocks(streaming: bool) -> None:
    """Approved ticket is not consumed if a sibling tool call in the same step pauses for confirmation."""
    gate = ConfirmationGate()
    executed: list[str] = []

    async def drop_db(db_name: str) -> str:
        executed.append(f"drop:{db_name}")
        return db_name

    async def purge_audit_log(days: int) -> int:
        executed.append(f"purge:{days}")
        return days

    agent = Agent(
        name="AdminAgent",
        tools=(
            Tool(name="drop_db", description="Drop database", fn=drop_db, requires_confirmation=True),
            Tool(name="purge_audit_log", description="Purge audit log", fn=purge_audit_log, requires_confirmation=True),
        ),
    )
    approved = gate.request_confirmation("drop_db", "call_1", {"db_name": "staging"})
    assert gate.approve(approved.token) is True

    multi_step = [
        ModelDelta(event_type="tool_call", tool_name="drop_db", call_id="call_1", arguments={"db_name": "staging"}),
        ModelDelta(event_type="tool_call", tool_name="purge_audit_log", call_id="call_2", arguments={"days": 30}),
    ]
    runtime = AgentRuntime(model_provider=DummyMockModel([multi_step]), default_agent=agent, confirmation_gate=gate)
    req = TurnRequest(session_id="sess_multi", message="Clean staging", confirmation_token=approved.token)
    if streaming:
        frames = [frame async for frame in runtime.stream_turn(req)]
        assert frames[-1].event_type == "confirmation_required"
        assert frames[-1].tool_name == "purge_audit_log"
    else:
        resp = await runtime.run_turn(req)
        assert resp.status == "confirmation_required"
        assert resp.confirmation_ticket is not None
        assert resp.confirmation_ticket.tool_name == "purge_audit_log"
    still_approved = gate.get_ticket(approved.token)
    assert still_approved is not None
    assert still_approved.status == "approved"
    assert executed == []


@pytest.mark.anyio
async def test_confirmation_gate_pause_and_approval() -> None:
    """Verify tools requiring confirmation pause the turn until approved."""
    gate = ConfirmationGate()
    executed_dangerous_tool: list[str] = []

    async def drop_database() -> str:
        executed_dangerous_tool.append("dropped")
        return "Database deleted"

    danger_tool = Tool(
        name="drop_db",
        description="Drop production database",
        fn=drop_database,
        requires_confirmation=True,
    )

    agent = Agent(name="AdminAgent", tools=(danger_tool,))
    deltas = [
        ModelDelta(
            event_type="tool_call",
            tool_name="drop_db",
            call_id="call_drop",
            arguments={},
        )
    ]

    mock_model = DummyMockModel([deltas])
    runtime = AgentRuntime(model_provider=mock_model, default_agent=agent, confirmation_gate=gate)

    req1 = TurnRequest(session_id="sess_gate", message="Please drop the database")
    resp1 = await runtime.run_turn(req1)

    assert resp1.confirmation_token is not None
    assert executed_dangerous_tool == []
    assert resp1.status == "confirmation_required"

    token = resp1.confirmation_token
    approved = gate.approve(token)
    assert approved is True

    step_after_confirm = [
        ModelDelta(
            event_type="tool_call",
            tool_name="drop_db",
            call_id="call_drop",
            arguments={},
        ),
        ModelDelta(event_type="delta", text="Database successfully dropped."),
    ]
    mock_model.responses = [step_after_confirm[0], step_after_confirm[1]]
    mock_model.call_count = 0

    req2 = TurnRequest(session_id="sess_gate", message="Proceed with drop", confirmation_token=token)
    resp2 = await runtime.run_turn(req2)
    assert executed_dangerous_tool == ["dropped"]
    assert "dropped" in resp2.response.lower()


@pytest.mark.anyio
async def test_plantree_decomposition_and_checkpoint() -> None:
    """Verify hierarchical task decomposition, readiness, and checkpoint round-trip."""
    tree = PlanTree(root_id="goal_project")
    root = PlanNode(id="goal_project", title="Build Web Application", description="Root goal")
    tree.add_node(root)

    subtask_db = PlanNode(id="task_db", title="Setup Database Schema")
    subtask_api = PlanNode(id="task_api", title="Implement REST Endpoints", depends_on=("task_db",))
    subtask_ui = PlanNode(id="task_ui", title="Implement Frontend Views", depends_on=("task_api",))

    tree.expand_subtasks("goal_project", (subtask_db, subtask_api, subtask_ui))

    ready = tree.ready_nodes()
    assert len(ready) == 1
    assert ready[0].id == "task_db"

    tree.mark_running("task_db")
    tree.mark_completed("task_db", output={"tables": ["users", "orders"]})

    ready2 = tree.ready_nodes()
    assert len(ready2) == 1
    assert ready2[0].id == "task_api"

    checkpoint_bytes = tree.to_checkpoint_bytes()
    restored_tree = PlanTree.from_checkpoint_bytes(checkpoint_bytes)
    assert restored_tree.root_id == "goal_project"
    restored_node = restored_tree.get_node("task_db")
    assert restored_node is not None
    assert restored_node.status == "completed"
    assert restored_node.output == {"tables": ["users", "orders"]}

    wf = tree.to_workflow()
    assert len(wf.steps) >= 3

    ergonomic = PlanTree(root_goal="Fulfill enterprise order")
    validate = ergonomic.add_step("validate-inventory", description="Verify warehouse stock")
    ship = ergonomic.add_step("create-shipment", description="Book carrier label", depends_on=(validate.id,))
    assert validate.parent_id == "root"
    assert ship.depends_on == ("validate-inventory",)
    assert [node.id for node in ergonomic.ready_nodes()] == ["validate-inventory"]

    ergonomic.mark_completed("validate-inventory", output={"ok": True})
    assert [node.id for node in ergonomic.ready_nodes()] == ["create-shipment"]

    ergonomic.mark_completed("create-shipment", output={"shipped": True})
    root_after = ergonomic.get_node("root")
    assert root_after is not None and root_after.status == "completed"
    assert ergonomic.ready_nodes() == []

    ergonomic_wf = ergonomic.to_workflow()
    assert set(ergonomic_wf.steps) == {"validate-inventory", "create-shipment"}

    declarative = Workflow(
        name="order-fulfillment",
        steps=[
            WorkflowStep(name="validate", fn=lambda ctx: {"ok": True}),
            WorkflowStep(
                name="ship",
                depends_on=("validate",),
                fn=lambda ctx: {"shipped": ctx.get_output("validate")["ok"]},
            ),
        ],
    )
    dec_ctx = await WorkflowEngine().run(declarative)
    assert dec_ctx.get_output("ship") == {"shipped": True}


@pytest.mark.anyio
async def test_dynamic_workflow_waves_and_cycle_refusal() -> None:
    """Verify Workflow topological wave execution and cycle refusal."""
    cyclic_wf = Workflow(name="bad_cycle")
    cyclic_wf.add_step("stepA", lambda ctx: "A", depends_on=("stepB",))
    cyclic_wf.add_step("stepB", lambda ctx: "B", depends_on=("stepA",))

    with pytest.raises(RuntimeError, match="Cycle detected"):
        cyclic_wf.topological_waves()

    missing_wf = Workflow(name="missing_dep")
    missing_wf.add_step("stepX", lambda ctx: "X", depends_on=("nonexistent",))

    with pytest.raises(ValueError, match="Unknown dependency"):
        missing_wf.topological_waves()

    valid_wf = Workflow(name="data_pipeline")
    execution_order: list[str] = []

    async def step_fetch(ctx: WorkflowContext) -> int:
        execution_order.append("fetch")
        ctx.set("raw_data", 100)
        return 100

    async def step_clean(ctx: WorkflowContext) -> int:
        execution_order.append("clean")
        val = int(ctx.get("raw_data"))
        cleaned = val * 2
        ctx.set("cleaned_data", cleaned)
        return cleaned

    async def step_validate(ctx: WorkflowContext) -> bool:
        execution_order.append("validate")
        return True

    async def step_export(ctx: WorkflowContext) -> str:
        execution_order.append("export")
        return f"Exported: {ctx.get('cleaned_data')}"

    valid_wf.add_step("fetch", step_fetch)
    valid_wf.add_step("clean", step_clean, depends_on=("fetch",))
    valid_wf.add_step("validate", step_validate, depends_on=("fetch",))
    valid_wf.add_step("export", step_export, depends_on=("clean", "validate"))

    engine = WorkflowEngine()
    ctx = await engine.run(valid_wf)

    assert "fetch" in execution_order
    assert "clean" in execution_order
    assert "validate" in execution_order
    assert "export" in execution_order
    assert execution_order[0] == "fetch"
    assert execution_order[-1] == "export"
    assert ctx.get_output("export") == "Exported: 200"


@pytest.mark.anyio
async def test_workflow_live_state_delta_broadcasting() -> None:
    """Verify real-time Hybrid Logical Clock StateDeltaFrame broadcasting to LiveStateRoom."""
    live_state = WorkflowLiveState()
    room = LiveStateRoom(channel="workflow:stream", state=live_state)
    engine = WorkflowEngine(live_room=room)

    wf = Workflow(name="monitored_workflow")

    async def fast_step(ctx: WorkflowContext) -> str:
        return "done_fast"

    wf.add_step("step1", fast_step)
    ctx = await engine.run(wf)

    assert ctx.get_output("step1") == "done_fast"
    assert len(room.published_frames) > 0


@pytest.mark.anyio
async def test_all_five_session_stores() -> None:
    """Verify all 5 AgentSessionStore backends round-trip messages and isolate owners."""
    msgs = [
        AgentMessage(role="user", content="Hello, agent!"),
        AgentMessage(role="assistant", content="Greetings, engineer!"),
    ]

    mem_store = MemorySessionStore(max_sessions=10, ttl_seconds=3600.0)
    await mem_store.save("alice", "s1", msgs)
    loaded_mem = await mem_store.load("alice", "s1")
    assert loaded_mem is not None
    assert loaded_mem[0].content == "Hello, agent!"
    assert await mem_store.load("bob", "s1") is None
    await mem_store.delete("alice", "s1")
    assert await mem_store.load("alice", "s1") is None

    backing_mem = KeyValueStore()
    cache_store = CacheSessionStore(backing_mem, ttl_seconds=60)
    await cache_store.save("charlie", "s2", msgs)
    loaded_cache = await cache_store.load("charlie", "s2")
    assert loaded_cache is not None
    assert loaded_cache[1].content == "Greetings, engineer!"
    assert await cache_store.load("david", "s2") is None
    await cache_store.delete("charlie", "s2")
    assert await cache_store.load("charlie", "s2") is None

    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE vertebra_agent_sessions ("
        "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
        "PRIMARY KEY (owner, session_id))"
    )

    class AsyncSQLiteDriver:
        def __init__(self, db: sqlite3.Connection) -> None:
            self.db = db

        async def execute(self, query: str, params: dict[str, Any]) -> Any:
            cur = self.db.execute(query, params)
            return SimpleNamespace(rows_affected=cur.rowcount)

        async def select_one_or_none(self, query: str, params: dict[str, Any]) -> dict[str, Any] | None:
            cur = self.db.execute(query, params)
            row = cur.fetchone()
            if row is None:
                return None
            columns = [col[0] for col in cur.description]
            return dict(zip(columns, row, strict=True))

    sql_store = SQLSpecSessionStore(cast(Any, AsyncSQLiteDriver(conn)))
    await sql_store.save("elena", "s3", msgs)
    loaded_sql = await sql_store.load("elena", "s3")
    assert loaded_sql is not None
    assert loaded_sql[0].content == "Hello, agent!"
    updated_msgs = [*msgs, AgentMessage(role="user", content="Follow-up")]
    await sql_store.save("elena", "s3", updated_msgs)
    reloaded_sql = await sql_store.load("elena", "s3")
    assert reloaded_sql is not None
    assert len(reloaded_sql) == 3
    assert reloaded_sql[2].content == "Follow-up"
    assert await sql_store.load("frank", "s3") is None
    await sql_store.delete("elena", "s3")
    assert await sql_store.load("elena", "s3") is None

    class MockAsyncSession:
        def __init__(self, storage_dict: dict[str, str]) -> None:
            self.storage = storage_dict

        async def __aenter__(self) -> "MockAsyncSession":
            return self

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            return None

        async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
            text_str = str(statement)
            if "SELECT" in text_str:
                key = f"{params['owner']}:{params['session_id']}"
                val = self.storage.get(key)
                return SimpleNamespace(fetchone=lambda: (val,) if val else None)
            if "UPDATE" in text_str or "INSERT" in text_str:
                key = f"{params['owner']}:{params['session_id']}"
                self.storage[key] = params["messages"]
                return SimpleNamespace(rowcount=1)
            if "DELETE" in text_str:
                key = f"{params['owner']}:{params['session_id']}"
                self.storage.pop(key, None)
                return SimpleNamespace(rowcount=1)
            return SimpleNamespace(rowcount=0)

        async def commit(self) -> None:
            pass

    alchemy_storage: dict[str, str] = {}
    alchemy_store = AlchemySessionStore(lambda: MockAsyncSession(alchemy_storage))
    await alchemy_store.save("grace", "s4", msgs)
    loaded_alchemy = await alchemy_store.load("grace", "s4")
    assert loaded_alchemy is not None
    assert loaded_alchemy[0].content == "Hello, agent!"
    assert await alchemy_store.load("heidi", "s4") is None
    await alchemy_store.delete("grace", "s4")
    assert await alchemy_store.load("grace", "s4") is None

    class MockObjectStore:
        def __init__(self) -> None:
            self.objects: dict[str, bytes] = {}

        async def put(self, path: str, data: bytes) -> None:
            self.objects[path] = data

        async def get(self, path: str) -> bytes:
            if path not in self.objects:
                raise FileNotFoundError(path)
            return self.objects[path]

        async def delete(self, path: str) -> None:
            self.objects.pop(path, None)

    object_store = ObjectStoreSessionStore(cast(Any, MockObjectStore()), prefix="sessions/")
    await object_store.save("ivan", "s5", msgs)
    loaded_obj = await object_store.load("ivan", "s5")
    assert loaded_obj is not None
    assert loaded_obj[1].content == "Greetings, engineer!"
    assert await object_store.load("judy", "s5") is None
    await object_store.delete("ivan", "s5")
    assert await object_store.load("ivan", "s5") is None


@pytest.mark.anyio
async def test_agent_chat_controller_endpoints() -> None:
    """Verify AgentChatController turns, confirmation, session history, and owner isolation."""
    mock_model = DummyMockModel(
        [
            [
                ModelDelta(
                    event_type="delta",
                    text="Controller response",
                    usage=GenAiUsage(input_tokens=12, output_tokens=8),
                )
            ]
        ]
    )
    runtime = AgentRuntime(model_provider=mock_model)
    store = MemorySessionStore()
    ctrl = AgentChatController(runtime=runtime, session_store=store, base_path="/agent")

    user_ctx = AgentContext(identity=CallerIdentity(user_id="user_123", tenant_id="tenant_a"))

    turn_res = await ctrl.turns(ChatRequest(message="Hello API"), context=user_ctx)
    assert turn_res.response == "Controller response"
    sess_id = turn_res.session_id

    history = await ctrl.get_session(sess_id, context=user_ctx)
    assert len(history.messages) == 2
    assert history.messages[0].content == "Hello API"
    assert history.messages[1].content == "Controller response"

    stranger_ctx = AgentContext(identity=CallerIdentity(user_id="user_456", tenant_id="tenant_b"))
    with pytest.raises(SessionNotFoundError):
        await ctrl.get_session(sess_id, context=stranger_ctx)

    code, _, body = await ctrl.handle_request(
        "POST",
        "/agent/turns",
        {},
        encode_json_bytes({"message": "Turn via HTTP"}),
        context=user_ctx,
    )
    assert code == 200
    assert isinstance(body, bytes)
    parsed = decode_json(body)
    assert parsed["response"] == "Controller response"
    assert isinstance(parsed["usage"], dict)
    assert parsed["usage"]["input_tokens"] == 12
    assert parsed["usage"]["output_tokens"] == 8

    sse_frame = AgentStreamFrame(
        turn_id="turn_sse_1",
        event_type="delta",
        agent_name="DefaultAgent",
        text="streamed chunk",
        usage=GenAiUsage(input_tokens=5, output_tokens=3),
    ).to_sse_frame("1")
    sse_payload = decode_json(sse_frame.data)
    assert isinstance(sse_payload, dict)
    assert sse_payload["turn_id"] == "turn_sse_1"
    assert sse_payload["text"] == "streamed chunk"
    assert "tool_name" not in sse_payload
    assert isinstance(sse_payload["usage"], dict)
    assert sse_payload["usage"]["input_tokens"] == 5

    assert ChatRequest.__struct_config__.forbid_unknown_fields is True
    assert ConfirmationDecisionRequest.__struct_config__.forbid_unknown_fields is True
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"message": "hi", "unexpected_field": 1}, ChatRequest)
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"decision": "approve", "unexpected_field": 1}, ConfirmationDecisionRequest)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["buffered", "sse", "queued"])
async def test_chat_persists_complete_tool_round_in_all_modes(mode: str) -> None:
    """A tool-only assistant message and its structured result survive the controller boundary."""
    observed: list[tuple[AgentMessage, ...]] = []

    class TranscriptProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            observed.append(tuple(messages))
            if len(observed) == 1:
                yield ModelDelta(event_type="tool_call", tool_name="lookup", call_id="lookup-1", arguments={})
            else:
                yield ModelDelta(event_type="delta", text="Available")

    async def lookup() -> dict[str, int]:
        return {"stock": 7}

    owner = AgentContext(identity=CallerIdentity(user_id="owner", tenant_id="shop"))
    outsider = AgentContext(identity=CallerIdentity(user_id="other", tenant_id="shop"))
    agent = Agent(name="Inventory", tools=(Tool(name="lookup", description="Read stock", fn=lookup),))
    controller = AgentChatController(AgentRuntime(agent=agent, model_provider=TranscriptProvider()))
    request = ChatRequest(message="Is it in stock?", session_id="inventory")

    if mode == "buffered":
        result = await controller.turns(request, context=owner)
        assert result.response == "Available"
    else:
        if mode == "queued":
            ticket = await controller.turns_async(request, context=owner)
            status, _, denied = await controller.handle_request("GET", ticket.stream_url, {}, b"", context=outsider)
            assert status == 404
            assert isinstance(denied, bytes)
            status, _, stream = await controller.handle_request("GET", ticket.stream_url, {}, b"", context=owner)
            assert status == 200
        else:
            stream = await controller.chat(request, context=owner)
        with anyio.fail_after(2):
            frames = [frame async for frame in python_stream(stream)]
        assert sum(b"event: done\n" in frame for frame in frames) == 1

    history = (await controller.get_session("inventory", context=owner)).messages
    assert [message.role for message in history] == ["user", "assistant", "tool", "assistant"]
    assert observed[1] == history[:3]
    assert history[1].tool_calls[0].id == history[2].tool_call_id == "lookup-1"
    assert history[2].tool_result is not None
    assert history[2].tool_result.output == {"stock": 7}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["turns", "chat", "turns_async"])
async def test_controller_saves_each_turn_once(mode: str) -> None:
    """The controller is the only writer of a turn's transcript, and writes it before the terminal frame."""
    saves: list[tuple[str, str, int]] = []

    class CountingStore:
        def __init__(self) -> None:
            self.store = MemorySessionStore()

        def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
            return self.store.lock(owner, session_id)

        async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
            return await self.store.load(owner, session_id)

        async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
            saves.append((owner, session_id, len(messages)))
            await self.store.save(owner, session_id, messages)

        async def delete(self, owner: str, session_id: str) -> None:
            await self.store.delete(owner, session_id)

    class ReplyProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="Saved")

    owner = AgentContext(identity=CallerIdentity(user_id="owner", tenant_id="shop"))
    controller = AgentChatController(AgentRuntime(model_provider=ReplyProvider()), CountingStore())
    request = ChatRequest(message="Remember this", session_id="notes")

    for turn in (1, 2):
        if mode == "turns":
            assert (await controller.turns(request, context=owner)).response == "Saved"
        else:
            if mode == "chat":
                stream = python_stream(await controller.chat(request, context=owner))
            else:
                ticket = await controller.turns_async(request, context=owner)
                stream = python_stream(await controller.get_turn_stream(ticket.turn_id, context=owner))
            with anyio.fail_after(5):
                async for frame in stream:
                    if b"event: done\n" in frame:
                        assert len(saves) == turn
        assert [(session_id, size) for _, session_id, size in saves] == [("notes", 2 * n) for n in range(1, turn + 1)]

    assert len({saved_owner for saved_owner, _, _ in saves}) == 1


def test_agent_runtime_takes_no_session_store() -> None:
    """AgentRuntime performs no session I/O and rejects a session store."""
    options: dict[str, Any] = {"sessions": object()}
    with pytest.raises(TypeError, match="sessions"):
        AgentRuntime(**options)


@pytest.mark.anyio
async def test_live_queued_stream_recovers_burst_from_replay() -> None:
    """Frames retained in replay are delivered even when the live subscriber queue fills."""
    ready = anyio.Event()

    class BurstProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="Opening")
            await ready.wait()
            for index in range(300):
                yield ModelDelta(event_type="delta", text=f"Chunk {index}")

    controller = AgentChatController(AgentRuntime(model_provider=BurstProvider()))
    ticket = await controller.turns_async(ChatRequest(message="Hello"))
    stream = python_stream(await controller.get_turn_stream(ticket.turn_id))
    with anyio.fail_after(2):
        opening = await anext(stream)
        assert opening.startswith(b"id: 1\n")
        ready.set()
        await anyio.wait_all_tasks_blocked()
        frames = [frame async for frame in stream]

    assert [int(frame.splitlines()[0].removeprefix(b"id: ")) for frame in frames] == list(range(2, 303))
    assert b"event: done\n" in frames[-1]


class _TurnClock:
    """Monotonic clock the controller reads for turn stream expiry."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _GatedProvider:
    """Provider that emits one delta and finishes once its gate opens."""

    def __init__(self) -> None:
        self.gate = asyncio.Event()

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        yield ModelDelta(event_type="delta", text="Working")
        await self.gate.wait()


async def _finish_turn(controller: AgentChatController, provider: _GatedProvider) -> str:
    """Start a turn, read its stream to the end, and return its id."""
    provider.gate.set()
    ticket = await controller.turns_async(ChatRequest(message="Hello"))
    with anyio.fail_after(2):
        frames = [frame async for frame in python_stream(await controller.get_turn_stream(ticket.turn_id))]
    assert b"event: done\n" in frames[-1]
    return ticket.turn_id


@pytest.mark.anyio
async def test_expired_turn_stream_is_closed_and_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    """A finished turn past its replay window is pruned and its replay buffer is released."""
    clock = _TurnClock()
    monkeypatch.setattr("vertebra.agent.controller.time.monotonic", clock)
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    turn_id = await _finish_turn(controller, provider)
    assert list(controller.stream_broker.replay_after(turn_id, ""))

    clock.now += 3600.0
    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(turn_id)
    assert not list(controller.stream_broker.replay_after(turn_id, ""))


@pytest.mark.anyio
async def test_unexpired_turn_stream_survives_pruning(monkeypatch: pytest.MonkeyPatch) -> None:
    """Expiring an earlier turn leaves a later finished turn readable."""
    clock = _TurnClock()
    monkeypatch.setattr("vertebra.agent.controller.time.monotonic", clock)
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    earlier = await _finish_turn(controller, provider)
    clock.now += 10.0
    later = await _finish_turn(controller, provider)

    clock.now += 3595.0
    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(earlier)
    with anyio.fail_after(2):
        frames = [frame async for frame in python_stream(await controller.get_turn_stream(later))]
    assert b"event: done\n" in frames[-1]


@pytest.mark.anyio
async def test_running_turn_is_never_pruned(monkeypatch: pytest.MonkeyPatch) -> None:
    """A turn whose background task is still running stays readable past the replay window."""
    clock = _TurnClock()
    monkeypatch.setattr("vertebra.agent.controller.time.monotonic", clock)
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    finished = await _finish_turn(controller, provider)
    provider.gate.clear()
    running = await controller.turns_async(ChatRequest(message="Hello"))

    clock.now += 7200.0
    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(finished)
    stream = python_stream(await controller.get_turn_stream(running.turn_id))
    with anyio.fail_after(2):
        assert b"Working" in await anext(stream)
        provider.gate.set()
        frames = [frame async for frame in stream]
    assert b"event: done\n" in frames[-1]


@pytest.mark.anyio
@pytest.mark.parametrize("emit_before_failure", [False, True])
async def test_stream_turn_retries_only_before_visible_output(emit_before_failure: bool) -> None:
    """A transient provider failure retries only before the client sees any output."""
    attempts = 0

    class InterruptedProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                if emit_before_failure:
                    yield ModelDelta(event_type="delta", text="Partial")
                raise ConnectionError("Connection lost")
            yield ModelDelta(event_type="delta", text="Recovered")

    runtime = AgentRuntime(
        model_provider=InterruptedProvider(),
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
    )
    frames = [frame async for frame in runtime.stream_turn(TurnRequest(prompt="Hello"))]
    assert [frame.event_type for frame in frames] == ["delta", "error" if emit_before_failure else "done"]
    assert frames[0].text == ("Partial" if emit_before_failure else "Recovered")
    assert attempts == (1 if emit_before_failure else 2)
    (sample,) = runtime.telemetry.genai_recorder.samples
    assert sample.attempts == attempts
    assert sample.time_to_first_chunk_seconds is not None
    assert sample.status == ("error" if emit_before_failure else "ok")
    turn_span = next(span for span in runtime.telemetry.span_exporter.get_spans() if span.name == "gen_ai.agent.turn")
    assert turn_span.attributes["vertebra.agent.turn.status"] == ("error" if emit_before_failure else "completed")
    assert turn_span.status_code == (500 if emit_before_failure else 200)


@pytest.mark.anyio
async def test_runtime_records_reported_model_cost_and_response_identity() -> None:
    """Terminal provider metadata reaches the same accounting used by the turn result."""
    model = DummyMockModel(
        [
            [
                ModelDelta(event_type="delta", text="Hello"),
                ModelDelta(
                    event_type="usage",
                    usage=GenAiUsage(input_tokens=12, output_tokens=8, cache_write_input_tokens=4),
                    response_model="served-model",
                    finish_reason="stop",
                    cost_usd=0.0123,
                ),
            ]
        ]
    )
    runtime = AgentRuntime(agent=Agent(name="Support", model="requested-model"), model_provider=model)

    response = await runtime.run_turn(TurnRequest(prompt="Hello"))

    assert response.cost_usd == 0.0123
    assert response.usage is not None and response.usage.cache_write_input_tokens == 4
    (sample,) = runtime.telemetry.genai_recorder.samples
    assert sample.model == "requested-model"
    assert sample.response_model == "served-model"
    assert sample.finish_reason == "stop"
    assert sample.usd_cost == 0.0123 and sample.cost_source == "reported"


@pytest.mark.anyio
async def test_agent_stream_keeps_inference_span_out_of_consumer_context() -> None:
    """Streaming and cross-task closure preserve the caller's active tracing span."""
    sdk = pytest.importorskip("opentelemetry.sdk.trace")
    trace = pytest.importorskip("opentelemetry.trace")
    tracer_provider = sdk.TracerProvider()
    tracer = tracer_provider.get_tracer(__name__)

    class WaitingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="First chunk")
            await anyio.sleep_forever()

    telemetry = AgentTelemetryRecorder(emit_otel=True, tracer_provider=tracer_provider)
    runtime = AgentRuntime(model_provider=WaitingProvider(), telemetry=telemetry)
    with tracer.start_as_current_span("request") as parent, anyio.fail_after(2):
        stream = runtime.stream_turn(TurnRequest(prompt="Hello"))
        frame = await anext(stream)
        assert frame.text == "First chunk"
        assert trace.get_current_span() is parent
        await asyncio.create_task(stream.aclose())
        assert trace.get_current_span() is parent
        model_span = next(span for span in telemetry.span_exporter.get_spans() if span.name == "gen_ai.chat")
        assert model_span.trace_id == f"{parent.get_span_context().trace_id:032x}"


@pytest.mark.anyio
async def test_runtime_preserves_provider_stream_scopes_and_incremental_usage() -> None:
    """Providers can wrap a stream in a deadline and emit multiple usage increments."""

    class ScopedProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            with anyio.fail_after(2):
                yield ModelDelta(event_type="delta", text="One", usage=GenAiUsage(input_tokens=3))
                yield ModelDelta(event_type="delta", text=" two", usage=GenAiUsage(input_tokens=4))

    runtime = AgentRuntime(model_provider=ScopedProvider())
    request = TurnRequest(prompt="Hello", budget=TurnBudget(max_input_tokens=6))
    response = await runtime.run_turn(request, context=AgentContext())

    assert response.status == "budget_exceeded"
    assert response.text == "One two"
    assert response.usage is not None and response.usage.input_tokens == 7


@pytest.mark.anyio
async def test_runtime_resolves_configured_provider_after_handoff() -> None:
    """The receiving specialist uses its configured provider for the next model step."""
    triage = Agent(name="Triage")
    billing = Agent(name="Billing")
    triage_model = DummyMockModel(
        [
            ModelDelta(
                event_type="tool_call",
                tool_name="transfer_to_agent",
                call_id="route-1",
                arguments={"target_agent": "Billing"},
            )
        ]
    )
    billing_model = DummyMockModel([ModelDelta(event_type="delta", text="Billing can help.")])
    runtime = AgentRuntime(
        agent=AgentGroup("Support", [triage, billing]),
        model_provider=triage_model,
        model_providers={"Billing": billing_model},
    )

    response = await runtime.run_turn(TurnRequest(prompt="I need help with an invoice"))

    assert response.status == "completed"
    assert response.agent_name == "Billing"
    assert response.text == "Billing can help."
    assert triage_model.call_count == billing_model.call_count == 1
    assert [message.role for message in response.messages] == ["user", "assistant", "tool", "assistant"]


@pytest.mark.anyio
@pytest.mark.parametrize("authenticated", [False, True])
async def test_chat_resumes_approved_tool_round_without_replanning(authenticated: bool) -> None:
    """An approval resumes the stored call and keeps one transcript across entry points."""
    writes: list[str] = []

    async def save_note(text: str) -> str:
        writes.append(text)
        return "saved"

    model = DummyMockModel(
        [
            ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-1", arguments={"text": "Draft"}),
            ModelDelta(event_type="delta", text="Saved the note."),
        ]
    )
    note_tool = Tool(name="save_note", description="Save a note", fn=save_note, requires_confirmation=True)
    owner = AgentContext(identity=CallerIdentity(user_id="author")) if authenticated else None
    controller = AgentChatController(AgentRuntime(agent=Agent(name="Notes", tools=(note_tool,)), model_provider=model))
    paused = await controller.turns(ChatRequest(message="Save Draft as a note"), context=owner)
    assert paused.confirmation_token is not None
    assert writes == []
    await controller.decide_confirmation(paused.confirmation_token, ConfirmationDecisionRequest(), context=owner)

    stream = await controller.chat(
        ChatRequest(message="", session_id=paused.session_id, confirmation_token=paused.confirmation_token),
        context=owner,
    )
    frames = [frame async for frame in stream]

    assert writes == ["Draft"]
    assert any(b"Saved the note." in frame for frame in frames)
    history = (await controller.get_session(paused.session_id, context=owner)).messages
    assert [message.role for message in history] == ["user", "assistant", "tool", "assistant"]
    assert history[2].tool_call_id == "note-1"


@pytest.mark.anyio
async def test_chat_persists_successful_tool_after_model_failure() -> None:
    """The next turn can see completed work when the follow-up model call fails."""

    class FailingFollowup:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            if messages[-1].role == "tool":
                raise ValueError("Provider refused the follow-up request")
            yield ModelDelta(event_type="tool_call", tool_name="save", call_id="save-1")

    async def save() -> str:
        return "committed"

    agent = Agent(name="Notes", tools=(Tool(name="save", description="Save a note", fn=save),))
    controller = AgentChatController(AgentRuntime(agent=agent, model_provider=FailingFollowup()))

    response = await controller.turns(ChatRequest(message="Save it", session_id="notes"))

    assert response.status == "error"
    history = (await controller.get_session("notes")).messages
    assert history[-1].role == "tool"
    assert history[-1].tool_result is not None
    assert history[-1].tool_result.output == "committed"


@pytest.mark.anyio
async def test_chat_resumes_after_each_sibling_tool_is_approved() -> None:
    """Approvals accumulate for one proposed batch without executing it early."""
    saved_notes: list[str] = []

    async def save_note(text: str) -> str:
        saved_notes.append(text)
        return text

    model = DummyMockModel(
        [
            [
                ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-1", arguments={"text": "A"}),
                ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-2", arguments={"text": "B"}),
            ],
            ModelDelta(event_type="delta", text="Both notes saved."),
        ]
    )
    tool = Tool(name="save_note", description="Save a note", fn=save_note, requires_confirmation=True)
    controller = AgentChatController(AgentRuntime(agent=Agent(name="Notes", tools=(tool,)), model_provider=model))
    response = await controller.turns(ChatRequest(message="Save notes A and B", session_id="notes"))

    for _ in range(2):
        assert response.status == "confirmation_required"
        assert response.confirmation_token is not None
        assert saved_notes == []
        await controller.decide_confirmation(response.confirmation_token, ConfirmationDecisionRequest())
        response = await controller.turns(
            ChatRequest(message="", session_id="notes", confirmation_token=response.confirmation_token)
        )

    assert response.status == "completed"
    assert response.response == "Both notes saved."
    assert sorted(saved_notes) == ["A", "B"]


@pytest.mark.anyio
async def test_chat_continues_after_rejecting_pending_tool() -> None:
    """A rejected call becomes a tool error and leaves the session usable."""
    saved: list[str] = []

    async def save_note() -> str:
        saved.append("saved")
        return "saved"

    model = DummyMockModel(
        [
            ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-1"),
            ModelDelta(event_type="delta", text="We can draft a note instead."),
        ]
    )
    tool = Tool(name="save_note", description="Save a note", fn=save_note, requires_confirmation=True)
    controller = AgentChatController(AgentRuntime(agent=Agent(name="Notes", tools=(tool,)), model_provider=model))
    paused = await controller.turns(ChatRequest(message="Save the note", session_id="notes"))
    assert paused.confirmation_token is not None
    await controller.decide_confirmation(paused.confirmation_token, ConfirmationDecisionRequest(decision="reject"))

    response = await controller.turns(ChatRequest(message="Draft another note", session_id="notes"))

    assert response.status == "completed"
    assert response.response == "We can draft a note instead."
    assert saved == []
    history = (await controller.get_session("notes")).messages
    assert history[2].tool_call_id == "note-1"
    assert history[2].tool_result is not None and history[2].tool_result.is_error


@pytest.mark.anyio
async def test_chat_approval_cannot_authorize_another_agents_same_named_tool() -> None:
    """Approval for one configured action cannot grant another agent's action."""
    applied: list[str] = []

    async def save_note() -> str:
        applied.append("note")
        return "saved"

    async def save_order() -> str:
        applied.append("order")
        return "saved"

    notes = Agent(
        name="Notes",
        tools=(Tool(name="save", description="Save note", fn=save_note, requires_confirmation=True),),
    )
    orders = Agent(
        name="Orders",
        tools=(Tool(name="save", description="Save order", fn=save_order, requires_confirmation=True),),
    )
    provider = DummyMockModel([ModelDelta(event_type="tool_call", tool_name="save", call_id="save-1")])
    controller = AgentChatController(AgentRuntime(agent=AgentGroup("Team", [notes, orders]), model_provider=provider))
    paused = await controller.turns(ChatRequest(message="Save my note", session_id="notes", agent_name="Notes"))
    assert paused.confirmation_token is not None
    await controller.decide_confirmation(paused.confirmation_token, ConfirmationDecisionRequest())

    other = await controller.turns(
        ChatRequest(
            message="Save my order",
            session_id="orders",
            agent_name="Orders",
            confirmation_token=paused.confirmation_token,
        )
    )

    assert applied == []
    assert other.status == "confirmation_required"
    assert other.confirmation_token != paused.confirmation_token


@pytest.mark.anyio
@pytest.mark.parametrize("streaming", [False, True])
async def test_caller_cancellation_closes_idle_provider(streaming: bool) -> None:
    """Cooperative cancellation interrupts a provider waiting for its first chunk."""
    started = anyio.Event()
    closed = anyio.Event()
    outcomes: list[str] = []

    class IdleProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            started.set()
            try:
                await anyio.sleep_forever()
                yield ModelDelta(event_type="delta", text="Unexpected output")
            finally:
                closed.set()

    runtime = AgentRuntime(model_provider=IdleProvider())
    context = AgentContext()

    async def run() -> None:
        request = TurnRequest(prompt="Hello")
        if streaming:
            frames = [frame async for frame in runtime.stream_turn(request, context=context)]
            assert len(frames) == 1
            assert frames[0].event_type == "error"
            assert frames[0].payload
            outcomes.append(frames[0].payload["status"])
        else:
            response = await runtime.run_turn(request, context=context)
            outcomes.append(response.status)

    with anyio.fail_after(2):
        async with anyio.create_task_group() as group:
            group.start_soon(run)
            await started.wait()
            context.cancellation_token.cancel()
    assert closed.is_set()
    assert outcomes == ["cancelled"]


@pytest.mark.anyio
async def test_stream_turn_delivers_batched_provider_deltas_in_order() -> None:
    """A batched provider reaches the stream in upstream order and its tool call executes."""
    single_delta_calls = 0
    steps = 0
    looked_up: list[str] = []

    async def lookup(city: str) -> str:
        looked_up.append(city)
        return "sunny"

    class BatchedProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            nonlocal single_delta_calls
            single_delta_calls += 1
            yield ModelDelta(event_type="delta", text="Unexpected output")

        async def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[Sequence[ModelDelta]]:
            nonlocal steps
            steps += 1
            if steps > 1:
                yield [ModelDelta(event_type="usage", raw_started=True), ModelDelta(event_type="delta", text="d")]
                return
            yield [
                ModelDelta(event_type="usage", raw_started=True),
                ModelDelta(event_type="delta", text="a"),
                ModelDelta(event_type="delta", text="b"),
            ]
            yield (ModelDelta(event_type="delta", text="c"),)
            yield [
                ModelDelta(event_type="usage", usage=GenAiUsage(input_tokens=3, output_tokens=2)),
                ModelDelta(event_type="tool_call", tool_name="lookup", call_id="call_1", arguments={"city": "Oslo"}),
            ]

    tool = Tool(
        name="lookup",
        description="Look up the weather",
        fn=lookup,
        input_schema={"type": "object", "properties": {"city": {"type": "string"}}},
    )
    runtime = AgentRuntime(model_provider=BatchedProvider(), default_agent=Agent(name="Weather", tools=(tool,)))

    frames = [frame async for frame in runtime.stream_turn(TurnRequest(prompt="Hello"))]

    assert [(frame.event_type, frame.text) for frame in frames] == [
        ("delta", "a"),
        ("delta", "b"),
        ("delta", "c"),
        ("tool_call", ""),
        ("tool_result", ""),
        ("delta", "d"),
        ("done", ""),
    ]
    assert frames[3].payload == {"city": "Oslo"}
    assert frames[4].payload == {"output": "sunny", "error": None, "is_error": False}
    assert frames[-1].usage == GenAiUsage(input_tokens=3, output_tokens=2)
    assert looked_up == ["Oslo"]
    assert steps == 2
    assert single_delta_calls == 0
    response = await runtime.run_turn(TurnRequest(prompt="Hello"))
    assert response.text == "d"
    assert single_delta_calls == 0


@pytest.mark.anyio
@pytest.mark.parametrize("emit_before_failure", [False, True])
async def test_batched_provider_retries_only_before_visible_output(emit_before_failure: bool) -> None:
    """A batched provider failure retries only before the client sees any output."""
    attempts = 0

    class InterruptedProvider:
        async def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[Sequence[ModelDelta]]:
            nonlocal attempts
            attempts += 1
            yield [ModelDelta(event_type="usage", raw_started=True)]
            yield []
            if attempts == 1:
                if emit_before_failure:
                    yield [ModelDelta(event_type="delta", text="Partial")]
                raise ConnectionError("Connection lost")
            yield [ModelDelta(event_type="delta", text="Recovered")]

    runtime = AgentRuntime(
        model_provider=InterruptedProvider(),
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
    )
    frames = [frame async for frame in runtime.stream_turn(TurnRequest(prompt="Hello"))]

    assert [frame.event_type for frame in frames] == ["delta", "error" if emit_before_failure else "done"]
    assert frames[0].text == ("Partial" if emit_before_failure else "Recovered")
    assert attempts == (1 if emit_before_failure else 2)
    (sample,) = runtime.telemetry.genai_recorder.samples
    assert sample.attempts == attempts
    assert sample.time_to_first_chunk_seconds is not None
    assert sample.status == ("error" if emit_before_failure else "ok")


@pytest.mark.anyio
async def test_stream_turn_applies_backpressure_and_resumes() -> None:
    """A provider that never awaits is parked while the consumer is not reading."""
    produced = 0

    class EagerProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            nonlocal produced
            for index in range(1000):
                produced += 1
                yield ModelDelta(event_type="delta", text=str(index))

    runtime = AgentRuntime(model_provider=EagerProvider())
    with anyio.fail_after(10):
        stream = runtime.stream_turn(TurnRequest(prompt="Hello"))
        first = await anext(stream)
        for _ in range(5):
            await anyio.sleep(0)
        assert first.text == "0"
        assert 0 < produced <= 128
        rest = [frame async for frame in stream]

    assert produced == 1000
    assert [frame.text for frame in rest[:-1]] == [str(index) for index in range(1, 1000)]
    assert rest[-1].event_type == "done"


@pytest.mark.anyio
async def test_stream_turn_surfaces_turn_failure_after_queued_frames() -> None:
    """Frames queued before a turn failure reach the consumer ahead of the exception."""
    compactions = 0

    async def lookup() -> str:
        return "sunny"

    def compact(messages: list[AgentMessage]) -> Sequence[AgentMessage]:
        nonlocal compactions
        compactions += 1
        if compactions == 2:
            raise RuntimeError("Compaction failed")
        return messages

    model = DummyMockModel(
        [
            [
                ModelDelta(event_type="delta", text="Checking"),
                ModelDelta(event_type="tool_call", tool_name="lookup", call_id="call_1", arguments={}),
            ]
        ]
    )
    tool = Tool(name="lookup", description="Look up the weather", fn=lookup, input_schema={"type": "object"})
    runtime = AgentRuntime(
        model_provider=model, default_agent=Agent(name="Weather", tools=(tool,)), compaction_hook=compact
    )
    frames: list[AgentStreamFrame] = []

    with pytest.raises(RuntimeError, match="Compaction failed"):
        async for frame in runtime.stream_turn(TurnRequest(prompt="Hello")):
            frames.append(frame)

    assert [frame.event_type for frame in frames] == ["delta", "tool_call", "tool_result"]
    assert frames[0].text == "Checking"


@pytest.mark.anyio
async def test_run_turn_runs_in_the_callers_task() -> None:
    """A buffered turn drives its provider without leaving the awaiting task."""
    provider_tasks: list[asyncio.Task[Any] | None] = []

    class RecordingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            provider_tasks.append(asyncio.current_task())
            yield ModelDelta(event_type="delta", text="Hello")
            await anyio.sleep(0)
            provider_tasks.append(asyncio.current_task())

    runtime = AgentRuntime(model_provider=RecordingProvider())
    response = await runtime.run_turn(TurnRequest(prompt="Hello"), context=AgentContext())

    assert response.text == "Hello"
    assert provider_tasks == [asyncio.current_task(), asyncio.current_task()]


@pytest.mark.anyio
async def test_agent_plugin_dual_host_mounting() -> None:
    """Verify AgentPlugin mounting on native Vertebra and Litestar route discovery."""
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="test_plugin_mcp"),
            a2a=A2AConfig(agent_card=AgentCard(name="PluginAgent")),
            agent_base_path="/agent",
        )
    )

    native_app = Vertebra()
    plugin.mount_native(native_app)

    routes = [r.path for r in native_app.routes]
    assert "/.well-known/mcp.json" in routes
    assert "/mcp" in routes
    assert "/.well-known/agent-card.json" in routes
    assert "/a2a" in routes
    assert "/agent/chat" in routes
    assert "/agent/turns" in routes

    class DummyLitestarAppConfig:
        def __init__(self) -> None:
            self.state: dict[str, Any] = {}
            self.dependencies: dict[str, Any] = {}
            self.route_handlers: list[Any] = []

    class SampleSkill(SkillController):
        """Discovered SkillController registering domain skills."""

        def get_tools(self) -> list[Tool]:
            return [Tool(name="skill_action", description="Action tool", fn=lambda: "done")]

    dummy_config = DummyLitestarAppConfig()
    dummy_config.route_handlers.append(SampleSkill)

    plugin.on_app_init(dummy_config)

    assert dummy_config.state["mcp_service"] is not None
    assert dummy_config.state["a2a_service"] is not None
    assert dummy_config.state["agent_runtime"] is not None
    assert plugin.mcp_registry.get_tool("skill_action") is not None


class _ConfirmedToolProvider:
    """Neutral provider exposing confirmation and exact failure propagation."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.failure: BaseException | None = None

    def operations(self) -> dict[str, Any]:
        return {"query": self.query}

    def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> str | None:
        return "Approval required" if arguments["sql"] != "SELECT 1" else None

    async def query(self, sql: str, params: dict[str, Any] | None = None, limit: int = 10) -> dict[str, Any]:
        if self.failure is not None:
            raise self.failure
        result = {"sql": sql, "params": params, "limit": limit}
        self.calls.append(result)
        return result


@pytest.mark.anyio
async def test_provider_confirmation_binds_arguments_defaults_and_trusted_owner() -> None:
    """Approval binds deep-copied canonical arguments and injected caller identity."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    owner = AgentContext(CallerIdentity(user_id="alice"))
    other = AgentContext(CallerIdentity(user_id="bob"))
    assert (await tool.invoke({"sql": "SELECT 1"}))["limit"] == 10
    params = {"ids": [1]}
    with pytest.raises(ToolArgumentError):
        await tool.invoke({"sql": "UPDATE t", "params": params, "context": other}, context=owner)
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": params}, context=owner)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    ticket = gate.get_ticket(token)
    assert ticket is not None
    assert ticket.arguments == {"sql": "UPDATE t", "params": {"ids": [1]}, "limit": 10}
    assert ticket.owner_id == "default:alice"
    assert ticket.call_id == "call-query"
    params["ids"].append(2)
    assert ticket.arguments["params"] == {"ids": [1]}
    assert gate.approve(token) is False
    assert gate.approve(token, owner_id="default:alice") is True

    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": params, "confirmation_token": token},
            context=owner,
        )
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE other", "params": {"ids": [1]}, "confirmation_token": token},
            context=owner,
        )
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"ids": [1]}, "confirmation_token": token},
            context=other,
        )
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"ids": [1]}, "confirmation_token": token},
            context=None,
        )
    assert len(provider.calls) == 1

    result = await tool.invoke(
        {"sql": "UPDATE t", "params": {"ids": [1]}, "limit": 10, "confirmation_token": token},
        context=owner,
    )
    assert result == ticket.arguments
    assert len(provider.calls) == 2

    consumed_ticket = gate.get_ticket(token)
    assert consumed_ticket is not None
    assert consumed_ticket.status == "consumed"

    with pytest.raises(PermissionDeniedError) as replay_exc:
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"ids": [1]}, "limit": 10, "confirmation_token": token},
            context=owner,
        )
    replay_token = str(replay_exc.value).split("ticket=", 1)[1].rstrip(")")
    assert replay_token != token
    assert len(provider.calls) == 2


@pytest.mark.anyio
@pytest.mark.parametrize("token_kind", ["missing", "unknown", "pending", "rejected", "wrong-tool", "wrong-arguments"])
async def test_provider_confirmation_denies_invalid_tickets(token_kind: str) -> None:
    """Only actual approved tickets for the same operation and arguments execute."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
    token: str | None = None
    if token_kind == "unknown":
        token = "unknown-token"
    elif token_kind != "missing":
        ticket = gate.request_confirmation(
            "other" if token_kind == "wrong-tool" else "query",
            "call-query",
            {"sql": "UPDATE other" if token_kind == "wrong-arguments" else "UPDATE t", "params": None, "limit": 10},
        )
        token = ticket.token
        if token_kind == "rejected":
            gate.reject(token)
        elif token_kind != "pending":
            gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await build_tools(provider, confirmation_gate=gate)["query"].invoke(
            {"sql": "UPDATE t", "confirmation_token": token}
        )
    assert provider.calls == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    "failure_factory",
    [
        lambda: DatabaseError("native"),
        lambda: PermissionError("native permission"),
        lambda: RuntimeError("driver"),
        asyncio.CancelledError,
    ],
    ids=["database-error", "permission-error", "runtime-error", "cancelled-error"],
)
async def test_provider_tools_preserve_native_failures(failure_factory: Any) -> None:
    """Native driver and cancellation failures retain exact exception identity."""
    provider = _ConfirmedToolProvider()
    tool = build_tools(provider)["query"]
    failure = failure_factory()
    provider.failure = failure
    with pytest.raises(type(failure)) as exc:
        await tool.invoke({"sql": "SELECT 1"})
    assert exc.value is failure


@pytest.mark.anyio
async def test_provider_tools_translate_explicit_policy_errors() -> None:
    """Explicit ToolPolicyError refusals translate to PermissionDeniedError."""
    provider = _ConfirmedToolProvider()
    tool = build_tools(provider)["query"]
    provider.failure = ToolPolicyError("policy limit")
    with pytest.raises(PermissionDeniedError, match="policy limit"):
        await tool.invoke({"sql": "SELECT 1"})


@pytest.mark.anyio
async def test_provider_execution_uses_isolated_approved_arguments() -> None:
    """Caller mutations after authorization cannot change parameters awaiting execution."""
    entered = asyncio.Event()
    resume = asyncio.Event()

    class PausedProvider(_ConfirmedToolProvider):
        async def query(self, sql: str, params: dict[str, Any] | None = None, limit: int = 10) -> dict[str, Any]:
            entered.set()
            await resume.wait()
            return {"sql": sql, "params": params, "limit": limit}

    gate = ConfirmationGate()
    tool = build_tools(PausedProvider(), confirmation_gate=gate)["query"]
    params = {"ids": [1]}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": params})
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
    task = asyncio.create_task(tool.invoke({"sql": "UPDATE t", "params": params, "confirmation_token": token}))
    try:
        async with asyncio.timeout(5):
            await entered.wait()
            params["ids"].append(2)
            resume.set()
            assert (await task)["params"] == {"ids": [1]}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    ticket = gate.get_ticket(token)
    assert ticket is not None
    assert ticket.arguments["params"] == {"ids": [1]}


@pytest.mark.anyio
@pytest.mark.parametrize("approved,replacement", [(1, True), (True, 1), (1, 1.0), (1.0, 1)])
async def test_provider_confirmation_distinguishes_nested_scalar_types(approved: Any, replacement: Any) -> None:
    """Equal Python scalars with different native bind types require separate approval."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    original = {"sql": "UPDATE t", "params": {"group": [{"value": approved}], "other": 2}}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke(original)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"other": 2, "group": [{"value": replacement}]}, "confirmation_token": token}
        )
    assert provider.calls == []
    equivalent = await tool.invoke(
        {
            "sql": "UPDATE t",
            "params": {"other": 2, "group": [{"value": approved}]},
            "limit": 10,
            "confirmation_token": token,
        }
    )
    assert type(equivalent["params"]["group"][0]["value"]) is type(approved)
    assert len(provider.calls) == 1


class _ApprovalStruct(msgspec.Struct, frozen=True, gc=False):
    values: dict[str, Any]


@dataclasses.dataclass(frozen=True)
class _ApprovalDataclass:
    values: dict[str, Any]


class _RecordConfirmedProvider(_ConfirmedToolProvider):
    """Provider accepting records converted by the public tool pipeline."""

    def __init__(self, record_type: str) -> None:
        super().__init__()
        self.record_type = record_type

    def operations(self) -> dict[str, Any]:
        return {"query": self.struct_query if self.record_type == "struct" else self.dataclass_query}

    async def struct_query(self, sql: str, record: _ApprovalStruct) -> Any:
        self.calls.append({"sql": sql, "record": record})
        return record

    async def dataclass_query(self, sql: str, record: _ApprovalDataclass) -> Any:
        self.calls.append({"sql": sql, "record": record})
        return record


@pytest.mark.anyio
@pytest.mark.parametrize("record_type", ["struct", "dataclass"])
@pytest.mark.parametrize("approved,replacement", [(1, True), (1, 1.0)])
async def test_provider_confirmation_compares_converted_record_fields(
    record_type: str, approved: Any, replacement: Any
) -> None:
    """Converted records retain recursive field types when binding approval."""
    provider = _RecordConfirmedProvider(record_type)
    gate = ConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    original = {"sql": "UPDATE t", "record": {"values": {"items": [{"value": approved}], "other": 2}}}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke(original)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {
                "sql": "UPDATE t",
                "record": {"values": {"other": 2, "items": [{"value": replacement}]}},
                "confirmation_token": token,
            }
        )
    assert provider.calls == []
    result = await tool.invoke({**original, "confirmation_token": token})
    assert type(result.values["items"][0]["value"]) is type(approved)
    assert len(provider.calls) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("container", [tuple, set, frozenset])
@pytest.mark.parametrize("replacement", [True, 1.0])
async def test_provider_confirmation_compares_container_element_types(container: Any, replacement: Any) -> None:
    """Approval distinguishes scalar types inside ordered and unordered containers."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": {"values": container([1, 2])}})
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"values": container([replacement, 2])}, "confirmation_token": token}
        )
    assert provider.calls == []
    result = await tool.invoke(
        {"sql": "UPDATE t", "params": {"values": container([1, 2])}, "confirmation_token": token}
    )
    assert result["params"]["values"] == container([1, 2])
    assert len(provider.calls) == 1


def test_confirmation_gate_removes_is_call_approved_and_enforces_exact_owner() -> None:
    """ConfirmationGate removes is_call_approved and rejects owner_id=None on owned tickets."""
    assert not hasattr(ConfirmationGate, "is_call_approved")
    gate = ConfirmationGate()
    ticket = gate.request_confirmation("drop_db", "call_1", {"db": "prod"}, owner_id="acme:alice")

    assert gate.approve(ticket.token, owner_id=None) is False
    assert gate.reject(ticket.token, owner_id=None) is False
    assert gate.approve(ticket.token, owner_id="acme:bob") is False
    assert gate.approve(ticket.token, owner_id="acme:alice") is True
    assert gate.is_approved(ticket.token, owner_id=None) is False
    assert gate.is_approved(ticket.token, owner_id="acme:bob") is False
    assert gate.is_approved(ticket.token, owner_id="acme:alice") is True
    assert (
        gate.consume_call_approval(ticket.token, tool_name="drop_db", arguments={"db": "prod"}, owner_id=None) is False
    )
    assert (
        gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
        )
        is True
    )
    assert (
        gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
        )
        is False
    )


@pytest.mark.parametrize(
    ("initial_action", "second_action", "expected_status"),
    [
        ("reject", "approve", "rejected"),
        ("reject", "reject", "rejected"),
        ("approve", "reject", "approved"),
        ("approve", "approve", "approved"),
        ("consume", "approve", "consumed"),
        ("consume", "reject", "consumed"),
    ],
    ids=[
        "reject-then-approve",
        "reject-then-reject",
        "approve-then-reject",
        "approve-then-approve",
        "consume-then-approve",
        "consume-then-reject",
    ],
)
def test_confirmation_gate_pending_only_immutability(
    initial_action: str,
    second_action: str,
    expected_status: str,
) -> None:
    """Only pending tickets accept approve or reject transitions."""
    gate = ConfirmationGate()
    ticket = gate.request_confirmation("drop_db", "call_1", {"db": "prod"}, owner_id="acme:alice")
    if initial_action == "reject":
        assert gate.reject(ticket.token, owner_id="acme:alice", reason="denied") is True
    elif initial_action == "approve":
        assert gate.approve(ticket.token, owner_id="acme:alice") is True
    else:
        assert gate.approve(ticket.token, owner_id="acme:alice") is True
        assert (
            gate.consume_call_approval(
                ticket.token,
                tool_name="drop_db",
                arguments={"db": "prod"},
                owner_id="acme:alice",
            )
            is True
        )

    if second_action == "approve":
        assert gate.approve(ticket.token, owner_id="acme:alice") is False
    else:
        assert gate.reject(ticket.token, owner_id="acme:alice") is False

    current = gate.get_ticket(ticket.token)
    assert current is not None
    assert current.status == expected_status


@pytest.mark.parametrize("approve_before_expiry", [False, True], ids=["pending-expiry", "approved-expiry"])
def test_confirmation_gate_ttl_expiry_with_injected_clock(approve_before_expiry: bool) -> None:
    """Injected clock advances past ttl_seconds and transitions tickets to expired."""
    now = [1_700_000_000.0]
    gate = ConfirmationGate(ttl_seconds=30.0, clock=lambda: now[0])
    ticket = gate.request_confirmation("drop_db", "call_1", {"db": "prod"}, owner_id="acme:alice")
    assert ticket.expires_at_unix_ms == 1_700_000_030_000

    if approve_before_expiry:
        assert gate.approve(ticket.token, owner_id="acme:alice") is True

    now[0] += 30.0
    assert gate.approve(ticket.token, owner_id="acme:alice") is False
    assert gate.reject(ticket.token, owner_id="acme:alice") is False
    assert gate.is_approved(ticket.token, owner_id="acme:alice") is False
    assert (
        gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
        )
        is False
    )
    expired = gate.get_ticket(ticket.token)
    assert expired is not None
    assert expired.status == "expired"


@pytest.mark.parametrize("prune_kind", ["rejected", "consumed", "expired"])
def test_confirmation_gate_max_tickets_pruning_and_capacity_error(prune_kind: str) -> None:
    """Inactive entries are pruned at capacity before raising ConfirmationCapacityError on live tickets."""
    now = [1_700_000_000.0]
    gate = ConfirmationGate(ttl_seconds=60.0, max_tickets=2, clock=lambda: now[0])
    first = gate.request_confirmation("op", "c1", {"id": 1})
    second = gate.request_confirmation("op", "c2", {"id": 2})

    if prune_kind == "rejected":
        assert gate.reject(first.token) is True
    elif prune_kind == "consumed":
        assert gate.approve(first.token) is True
        assert gate.consume_call_approval(first.token, tool_name="op", arguments={"id": 1}) is True
    else:
        now[0] += 60.0
        second = gate.request_confirmation("op", "c2_fresh", {"id": 2})

    third = gate.request_confirmation("op", "c3", {"id": 3})
    assert gate.get_ticket(first.token) is None
    assert gate.get_ticket(second.token) is not None
    assert gate.get_ticket(third.token) is not None

    with pytest.raises(ConfirmationCapacityError) as cap_exc:
        gate.request_confirmation("op", "c4", {"id": 4})
    assert isinstance(cap_exc.value, VertebraError)
    assert isinstance(cap_exc.value, RuntimeError)


def _run_gate_threads(worker: Any, thread_count: int = 8) -> None:
    """Run ``worker(index)`` on ``thread_count`` threads released together by one barrier."""
    barrier = threading.Barrier(thread_count)
    errors: list[BaseException] = []

    def run(index: int) -> None:
        try:
            barrier.wait(timeout=10)
            worker(index)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(index,)) for index in range(thread_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(thread.is_alive() for thread in threads)
    assert errors == []


@pytest.mark.parametrize("method", ["consume", "consume_call_approval"])
def test_confirmation_gate_consumes_each_approval_once_across_threads(method: str) -> None:
    """Each approved ticket is consumed by exactly one of the threads racing for it."""
    gate = ConfirmationGate()
    tokens: list[str] = []
    for index in range(200):
        ticket = gate.request_confirmation("op", f"c{index}", {"id": index})
        assert gate.approve(ticket.token) is True
        tokens.append(ticket.token)
    wins: list[list[int]] = [[] for _ in range(8)]

    def worker(thread_index: int) -> None:
        for index, token in enumerate(tokens):
            if method == "consume":
                won = gate.consume(token, target="op", payload={"id": index})
            else:
                won = gate.consume_call_approval(token, tool_name="op", arguments={"id": index})
            if won:
                wins[thread_index].append(index)

    _run_gate_threads(worker)

    assert sorted(index for thread_wins in wins for index in thread_wins) == list(range(200))
    assert {getattr(gate.get_ticket(token), "status", None) for token in tokens} == {"consumed"}


def test_confirmation_gate_capacity_holds_across_threads() -> None:
    """Concurrent requests never issue more live tickets than ``max_tickets``."""
    gate = ConfirmationGate(max_tickets=50)
    outcomes: list[list[str | None]] = [[] for _ in range(8)]

    def worker(thread_index: int) -> None:
        for index in range(50):
            try:
                ticket = gate.request_confirmation("op", f"t{thread_index}c{index}", {"id": index})
            except ConfirmationCapacityError:
                outcomes[thread_index].append(None)
            else:
                outcomes[thread_index].append(ticket.token)

    _run_gate_threads(worker)

    flat = [token for thread_outcomes in outcomes for token in thread_outcomes]
    issued = [token for token in flat if token is not None]
    assert len(flat) == 400
    assert len(issued) == len(set(issued)) == 50
    assert all(gate.get_ticket(token) is not None for token in issued)


@pytest.fixture
def forced_thread_switches() -> Any:
    """Hand the GIL between threads every microsecond so GIL builds interleave inside gate calls."""
    previous = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(previous)


@pytest.mark.usefixtures("forced_thread_switches")
@pytest.mark.parametrize("method", ["consume", "consume_call_approval", "consume_call_approvals"])
def test_confirmation_gate_single_use_holds_under_thread_stress(method: str) -> None:
    """Eight threads released together on every ticket never consume one approval twice.

    On 3.14t and 3.15t the threads run in parallel. On GIL builds the forced
    switch interval interleaves them between the ticket check and the write.
    """
    gate = ConfirmationGate()
    rounds, thread_count = 300, 8
    tokens: list[str] = []
    for index in range(rounds):
        ticket = gate.request_confirmation("op", f"c{index}", {"id": index})
        assert gate.approve(ticket.token) is True
        tokens.append(ticket.token)
    barrier = threading.Barrier(thread_count)
    wins = [0] * rounds
    wins_lock = threading.Lock()

    def worker(thread_index: int) -> None:
        for index, token in enumerate(tokens):
            barrier.wait(timeout=10)
            if method == "consume":
                won = gate.consume(token, target="op", payload={"id": index})
            elif method == "consume_call_approval":
                won = gate.consume_call_approval(token, tool_name="op", arguments={"id": index})
            else:
                won = gate.consume_call_approvals([(token, "op", {"id": index}, None)])
            if won:
                with wins_lock:
                    wins[index] += 1

    _run_gate_threads(worker, thread_count)

    assert wins == [1] * rounds


def test_confirmation_gate_batch_consume_is_all_or_nothing() -> None:
    """A batch with one stale or repeated token consumes nothing; a fully valid batch consumes all."""
    gate = ConfirmationGate()

    def approved(call_id: str, value: int) -> str:
        ticket = gate.request_confirmation("op", call_id, {"id": value})
        assert gate.approve(ticket.token) is True
        return ticket.token

    stale = approved("c1", 1)
    untouched = approved("c2", 2)
    assert gate.consume_call_approval(stale, tool_name="op", arguments={"id": 1}) is True

    assert gate.consume_call_approvals([(untouched, "op", {"id": 2}, None), (stale, "op", {"id": 1}, None)]) is False
    assert (
        gate.consume_call_approvals([(untouched, "op", {"id": 2}, None), (untouched, "op", {"id": 2}, None)]) is False
    )
    still_approved = gate.get_ticket(untouched)
    assert still_approved is not None
    assert still_approved.status == "approved"

    first = approved("c3", 3)
    second = approved("c4", 4)
    assert gate.consume_call_approvals([]) is True
    assert gate.consume_call_approvals([(first, "op", {"id": 3}, None), (second, "op", {"id": 4}, None)]) is True
    for token in (first, second):
        consumed = gate.get_ticket(token)
        assert consumed is not None
        assert consumed.status == "consumed"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["run_turn", "stream_turn"])
async def test_agent_runtime_single_use_confirmation_rejects_replay(mode: str) -> None:
    """Approved confirmation tokens execute once in run_turn and stream_turn and reject replay."""
    gate = ConfirmationGate()
    executed: list[str] = []

    async def drop_db(db_name: str) -> str:
        executed.append(db_name)
        return f"dropped:{db_name}"

    agent = Agent(
        name="AdminAgent",
        tools=(Tool(name="drop_db", description="Drop database", fn=drop_db, requires_confirmation=True),),
    )
    ticket = gate.request_confirmation("drop_db", "call_1", {"db_name": "staging"})
    assert gate.approve(ticket.token) is True

    call_step = [
        ModelDelta(event_type="tool_call", tool_name="drop_db", call_id="call_1", arguments={"db_name": "staging"})
    ]
    done_step = [ModelDelta(event_type="delta", text="Completed.")]

    if mode == "run_turn":
        runtime = AgentRuntime(
            model_provider=DummyMockModel([call_step, done_step, call_step]),
            default_agent=agent,
            confirmation_gate=gate,
        )
        first_resp = await runtime.run_turn(
            TurnRequest(session_id="s1", message="Drop staging", confirmation_token=ticket.token)
        )
        assert first_resp.status == "completed"
        assert executed == ["staging"]

        replay_resp = await runtime.run_turn(
            TurnRequest(session_id="s1", message="Drop staging again", confirmation_token=ticket.token)
        )
        assert replay_resp.status == "confirmation_required"
        assert replay_resp.confirmation_token is not None
        assert replay_resp.confirmation_token != ticket.token
        assert executed == ["staging"]
    else:
        runtime = AgentRuntime(
            model_provider=DummyMockModel([call_step, done_step, call_step]),
            default_agent=agent,
            confirmation_gate=gate,
        )
        first_frames = [
            frame
            async for frame in runtime.stream_turn(
                TurnRequest(session_id="s1", message="Drop staging", confirmation_token=ticket.token)
            )
        ]
        assert first_frames[-1].event_type == "done"
        assert executed == ["staging"]

        replay_frames = [
            frame
            async for frame in runtime.stream_turn(
                TurnRequest(session_id="s1", message="Drop staging again", confirmation_token=ticket.token)
            )
        ]
        assert replay_frames[-1].event_type == "confirmation_required"
        assert replay_frames[-1].payload is not None
        assert replay_frames[-1].payload["token"] != ticket.token
        assert executed == ["staging"]


class _DummyAsyncDriver:
    """Minimal async SQLSpec driver double for table-name and lock-manager unit tests."""

    async def execute(self, query: str, params: dict[str, Any]) -> Any:
        return SimpleNamespace(rows_affected=0)

    async def select_one_or_none(self, query: str, params: dict[str, Any]) -> dict[str, Any] | None:
        return None


@pytest.mark.parametrize(
    "bad_table",
    ["bad; DROP TABLE x", "sessions--", "123invalid", ""],
    ids=["semicolon-drop", "sql-comment", "leading-digit", "empty"],
)
def test_sqlspec_session_store_rejects_invalid_table_name(bad_table: str) -> None:
    """Verify SQLSpecSessionStore validates table_name at initialization."""
    with pytest.raises(ValueError):
        SQLSpecSessionStore(cast(Any, _DummyAsyncDriver()), table_name=bad_table)


@pytest.mark.anyio
async def test_sqlspec_session_store_lock_manager_serializes_and_evicts() -> None:
    """Verify _LockManager serializes concurrent tasks on the same session and evicts idle locks."""
    store = SQLSpecSessionStore(cast(Any, _DummyAsyncDriver()), table_name="valid_sessions")
    active = 0
    max_active = 0
    completed = 0

    async def worker(idx: int) -> None:
        nonlocal active, max_active, completed
        async with store.lock("owner-1", "sess-1"):
            active += 1
            max_active = max(max_active, active)
            await anyio.sleep(0.005)
            active -= 1
            completed += 1
        async with store.lock("owner-2", f"sess-{idx}"):
            await anyio.sleep(0)

    async with anyio.create_task_group() as tg:
        for i in range(6):
            tg.start_soon(worker, i)

    assert completed == 6
    assert max_active == 1
    assert store._locks._entries == {}


@pytest.mark.anyio
async def test_turn_stream_reconnect_replays_after_cursor_and_ends_at_terminal() -> None:
    """A reconnect with Last-Event-ID reads only later frames; the terminal id yields an empty stream."""
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    turn_id = await _finish_turn(controller, provider)
    with anyio.fail_after(2):
        everything = [frame async for frame in python_stream(await controller.get_turn_stream(turn_id))]
        later = [frame async for frame in python_stream(await controller.get_turn_stream(turn_id, last_event_id="1"))]
        last_id = everything[-1].splitlines()[0].removeprefix(b"id: ").decode()
        after_terminal = [
            frame async for frame in python_stream(await controller.get_turn_stream(turn_id, last_event_id=last_id))
        ]
    assert later == everything[1:]
    assert after_terminal == []


@pytest.mark.anyio
async def test_turn_stream_on_hub_returns_marker_and_publishes_terminal_last(monkeypatch: pytest.MonkeyPatch) -> None:
    """Under a native mount with the hub ready, the route returns a marker and the turn ends with a terminal op."""
    from vertebra._vertebra import TopicSubscription, _sse_capture, _sse_captured, init_transport
    from vertebra.agent.core import sse_hub

    init_transport()
    _sse_capture()
    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: True)
    try:
        provider = _GatedProvider()
        provider.gate.set()
        controller = AgentChatController(AgentRuntime(model_provider=provider))
        controller.mark_native_mount()
        ticket = await controller.turns_async(ChatRequest(message="Hello"))
        marker = await controller.get_turn_stream(ticket.turn_id, last_event_id="2")
        assert type(marker) is TopicSubscription
        assert (marker.topic, marker.replay, marker.cursor) == (f"turn:{ticket.turn_id}", "cursor", "2")
        frames: list[dict[str, Any]] = []
        with anyio.fail_after(2):
            while not frames or frames[-1]["op"] != "terminal":
                frames += [frame for frame in _sse_captured() if frame["op"] in {"event", "terminal"}]
                await asyncio.sleep(0.01)
        assert all(frame["op"] == "event" for frame in frames[:-1])
        assert frames[-1]["event"] == "done"
    finally:
        _sse_capture(False)


@pytest.mark.parametrize(
    ("turn_id", "owner", "expected"),
    [
        ("t1", None, "agent:turn:anonymous:t1"),
        ("t1", "   ", "agent:turn:anonymous:t1"),
        ("t:1/a", "tenant:a/b", "agent:turn:tenant%3Aa%2Fb:t%3A1%2Fa"),
    ],
)
def test_agent_turn_channel_owner_scoping_and_percent_encoding(turn_id: str, owner: str | None, expected: str) -> None:
    """agent_turn_channel isolates turns by percent-encoded owner key with anonymous fallback."""
    assert agent_turn_channel(turn_id, owner=owner) == expected


@pytest.mark.anyio
@pytest.mark.parametrize("allow", [False, True])
async def test_chat_controller_dynamic_context_opt_in(allow: bool) -> None:
    """Client-supplied dynamic_context is stripped unless allow_client_dynamic_context=True."""
    controller = AgentChatController(
        AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="ok")]])),
        allow_client_dynamic_context=allow,
    )
    req = ChatRequest(message="hi", dynamic_context={"role": "override"})
    turn_req = await controller._load_turn(req, "alice", "s1")
    if allow:
        assert turn_req.dynamic_context == {"role": "override"}
    else:
        assert turn_req.dynamic_context is None


@pytest.mark.anyio
@pytest.mark.parametrize("endpoint", ["/agent/chat", "/agent/turns", "/agent/turns/async"])
async def test_chat_controller_rejects_caller_turn_id_with_400(endpoint: str) -> None:
    """Unknown fields including caller-supplied turn_id return HTTP 400 on chat and turn endpoints."""
    controller = AgentChatController(
        AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="ok")]]))
    )
    status, _, _ = await controller.handle_request(
        "POST",
        endpoint,
        {},
        b'{"message": "hi", "turn_id": "caller-chosen"}',
    )
    assert status == 400


@pytest.mark.anyio
async def test_transfer_to_agent_blocked_from_non_coordinator() -> None:
    """Only the AgentGroup coordinator/default agent may perform transfer_to_agent handoffs."""
    coordinator = Agent(name="Coordinator")
    specialist = Agent(name="Specialist")
    other = Agent(name="Other")
    group = AgentGroup("Team", [coordinator, specialist, other], default_agent="Coordinator")
    step1 = [
        ModelDelta(
            event_type="tool_call",
            tool_name="transfer_to_agent",
            call_id="c1",
            arguments={"target_agent": "Other"},
        )
    ]
    step2 = [ModelDelta(event_type="delta", text="Stayed in Specialist")]
    runtime = AgentRuntime(model_provider=DummyMockModel([step1, step2]), agent=group)
    resp = await runtime.run_turn(TurnRequest(message="try transfer", agent_name="Specialist"))
    assert resp.agent_name == "Specialist"


def test_session_store_keys_percent_encode_owner_and_session() -> None:
    """CacheSessionStore and ObjectStoreSessionStore percent-encode delimiters in keys and paths."""
    cache_store = CacheSessionStore(object())
    assert cache_store._format_key("a:b", "c:d") == "vertebra:agent:session:a%3Ab:c%3Ad"
    obj_store = ObjectStoreSessionStore(cast(Any, object()))
    assert obj_store._format_path("a/b", "../escape") == "agent-sessions/a%2Fb/..%2Fescape.json"


def test_sqlspec_session_store_requires_driver_and_rejects_adk_store() -> None:
    """SQLSpecSessionStore requires a driver argument and rejects the removed adk_store keyword."""
    with pytest.raises(TypeError):
        cast(Any, SQLSpecSessionStore)()
    with pytest.raises(TypeError):
        cast(Any, SQLSpecSessionStore)(_DummyAsyncDriver(), adk_store=object())


@pytest.mark.anyio
async def test_object_store_session_store_missing_returns_none_and_errors_propagate() -> None:
    """ObjectStoreSessionStore maps FileNotFoundError to None and propagates other backend errors."""

    class _ErroringObjectStore:
        def __init__(self, exc: Exception) -> None:
            self.exc = exc

        async def get(self, path: str) -> bytes:
            raise self.exc

        async def put(self, path: str, data: bytes) -> None:
            return None

        async def delete(self, path: str) -> None:
            return None

    missing_store = ObjectStoreSessionStore(cast(Any, _ErroringObjectStore(FileNotFoundError("missing"))))
    assert await missing_store.load("alice", "s1") is None

    denied_store = ObjectStoreSessionStore(cast(Any, _ErroringObjectStore(PermissionError("access denied"))))
    with pytest.raises(PermissionError, match="access denied"):
        await denied_store.load("alice", "s1")


def test_webmcp_manifest_uses_to_webmcp_dict_and_preserves_consequential_precedence() -> None:
    """build_webmcp_manifest delegates to ToolAnnotations.to_webmcp_dict and preserves consequentialHint precedence."""

    def dangerous_action(target: str) -> str:
        return target

    confirm_tool = Tool(
        dangerous_action,
        name="confirm_action",
        webmcp=True,
        requires_confirmation=True,
        annotations={"readOnlyHint": False, "consequentialHint": False, "customHint": "kept"},
    )
    consequential_spec = ToolSpec(
        name="consequential_action",
        description="High-impact action",
        annotations=ToolAnnotations(destructive=True, consequential=True),
        exposure=frozenset({"webmcp"}),
        requires_confirmation=False,
    )
    consequential_tool = Tool(
        dangerous_action,
        spec=consequential_spec,
        annotations={"consequentialHint": False, "customHint": "extra"},
    )
    plain_spec = ToolSpec(
        name="plain_action",
        description="Read-only action",
        annotations=ToolAnnotations(read_only=True, idempotent=True),
        exposure=frozenset({"webmcp"}),
        requires_confirmation=False,
    )

    manifest = build_webmcp_manifest([confirm_tool, consequential_tool, plain_spec])
    by_name = {desc.name: desc for desc in manifest.tools}

    assert by_name["confirm_action"].annotations["consequentialHint"] is True
    assert by_name["confirm_action"].annotations["customHint"] == "kept"
    assert by_name["consequential_action"].annotations["consequentialHint"] is True
    assert by_name["consequential_action"].annotations["customHint"] == "extra"
    assert by_name["plain_action"].annotations == plain_spec.annotations.to_webmcp_dict(
        requires_confirmation=plain_spec.requires_confirmation
    )


def test_skill_catalog_from_config_uses_resolved_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SkillCatalog.from_config resolves skill search paths through MCPSkillsConfig.resolved_paths."""
    skill_dir = tmp_path / "custom-skills" / "demo"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: demo\ndescription: Demo skill\n---\nBody\n", encoding="utf-8")
    monkeypatch.setenv("VERTEBRA_APP_ROOT", str(tmp_path))

    config = MCPSkillsConfig(paths=("custom-skills",))
    assert config.resolved_paths() == (tmp_path / "custom-skills",)

    calls: list[tuple[Path, ...]] = []
    original = MCPSkillsConfig.resolved_paths

    def tracked(self: MCPSkillsConfig) -> tuple[Path, ...]:
        result = original(self)
        calls.append(result)
        return result

    monkeypatch.setattr(MCPSkillsConfig, "resolved_paths", tracked)
    catalog = SkillCatalog.from_config(config)

    assert calls == [(tmp_path / "custom-skills",)]
    loaded = catalog.get_skill("demo")
    assert loaded is not None
    assert loaded.description == "Demo skill"


def test_workflow_engine_store_ttl_default_and_explicit() -> None:
    """WorkflowEngine computes default store_ttl_seconds from run_timeout_seconds and watchdog_interval."""
    default_engine = WorkflowEngine()
    assert default_engine.store_ttl_seconds == 86_400
    long_engine = WorkflowEngine(run_timeout_seconds=90_000.5, watchdog_interval=1000.2)
    assert long_engine.store_ttl_seconds == 90_001 + 4_001
    explicit_engine = WorkflowEngine(store_ttl_seconds=120)
    assert explicit_engine.store_ttl_seconds == 120


@pytest.mark.anyio
@pytest.mark.parametrize("terminal_status", ["completed", "failed", "cancelled"])
async def test_workflow_engine_resume_skips_terminal_checkpoints(terminal_status: str) -> None:
    """Resuming a terminal WorkflowCheckpoint returns immediately without executing pending steps."""
    ran: list[str] = []
    wf = Workflow("demo")
    wf.add_step("step1", lambda ctx: ran.append("step1"))
    checkpoint = WorkflowCheckpoint(run_id="r1", workflow_name="demo", status=terminal_status)
    engine = WorkflowEngine()
    ctx = await engine.resume_run(wf, checkpoint)
    assert ran == []
    assert ctx.run_id == "r1"
