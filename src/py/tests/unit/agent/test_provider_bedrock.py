"""Bedrock ConverseStream provider contract using SDK-shaped event streams."""

from base64 import b64decode, b64encode
from collections.abc import Iterator
from threading import Event
from typing import Any

import anyio
import pytest

from vertebra.agent import Agent, AgentRuntime, RetryPolicy, Tool, TurnBudget, TurnRequest
from vertebra.agent.agents import AgentMessage, ProviderReplay
from vertebra.agent.core.schema import ToolCall, ToolResult
from vertebra.agent.providers.bedrock import BedrockProvider
from vertebra.utils.serializers import encode_json


class EventStream:
    """Synchronous Bedrock SDK event iterator."""

    def __init__(self, events: list[dict[str, Any]]) -> None:
        self.events = events
        self.closed = False

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self.events)

    def close(self) -> None:
        self.closed = True


class BedrockClient:
    """Capture the exact ConverseStream requests made at the SDK boundary."""

    def __init__(self, streams: list[EventStream]) -> None:
        self.streams = streams
        self.requests: list[dict[str, Any]] = []

    def converse_stream(self, **payload: Any) -> dict[str, Any]:
        stream = self.streams[len(self.requests)]
        self.requests.append(payload)
        return {"stream": stream}


@pytest.mark.anyio
@pytest.mark.parametrize("successful", [True, False], ids=["tool-replay", "incomplete"])
async def test_bedrock_uses_terminal_reason_and_replays_signed_content(successful: bool) -> None:
    """Assemble one complete tool call and return its result with the signed reasoning."""
    first = EventStream(
        [
            {"messageStart": {"role": "assistant"}},
            {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"reasoningContent": {"text": "encoded thought"}}}},
            {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"reasoningContent": {"signature": "signed"}}}},
            {"contentBlockStop": {"contentBlockIndex": 0}},
            {
                "contentBlockStart": {
                    "contentBlockIndex": 1,
                    "start": {"toolUse": {"toolUseId": "id-1", "name": "lookup"}},
                }
            },
            {"contentBlockDelta": {"contentBlockIndex": 1, "delta": {"toolUse": {"input": '{"sku":'}}}},
            {"contentBlockDelta": {"contentBlockIndex": 1, "delta": {"toolUse": {"input": '"A"}'}}}},
            {"contentBlockStop": {"contentBlockIndex": 1}},
            {"messageStop": {"stopReason": "tool_use" if successful else "max_tokens"}},
            {"metadata": {"usage": {"inputTokens": 9, "outputTokens": 2, "cacheReadInputTokens": 2}}},
        ]
    )
    final = EventStream(
        [
            {"messageStart": {"role": "assistant"}},
            {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"text": "Found"}}},
            {"contentBlockStop": {"contentBlockIndex": 0}},
            {"messageStop": {"stopReason": "end_turn"}},
            {"metadata": {"usage": {"inputTokens": 12, "outputTokens": 1}}},
        ]
    )
    observed: list[str] = []

    async def lookup(sku: str) -> dict[str, int]:
        observed.append(sku)
        return {"quantity": 1}

    client = BedrockClient([first, final])
    provider = BedrockProvider("test-model", client=client)
    runtime = AgentRuntime(
        agent=Agent(name="test", system_instruction="Inspect stock", tools=(Tool(lookup),)), model_provider=provider
    )
    result = await runtime.run_turn(TurnRequest(prompt="Check stock for A"))

    initial = client.requests[0]
    assert initial["modelId"] == "test-model"
    assert initial["system"] == [{"text": "Inspect stock"}]
    assert initial["toolConfig"]["tools"][0]["toolSpec"]["name"] == "lookup"
    assert first.closed
    assert result.usage is not None
    if successful:
        assert result.status == "completed"
        assert result.text == "Found"
        assert observed == ["A"] and final.closed
        assert result.usage.input_tokens == 21 and result.usage.output_tokens == 3
        transcript = client.requests[1]["messages"]
        assert transcript[1]["content"] == [
            {"reasoningContent": {"reasoningText": {"text": "encoded thought", "signature": "signed"}}},
            {"toolUse": {"toolUseId": "id-1", "name": "lookup", "input": {"sku": "A"}}},
        ]
        assert transcript[2]["content"] == [
            {"toolResult": {"toolUseId": "id-1", "content": [{"json": {"quantity": 1}}]}}
        ]
    else:
        assert result.status == "error"
        assert result.usage.input_tokens == 9
        assert not observed and len(client.requests) == 1


@pytest.mark.anyio
async def test_bedrock_deadline_closes_late_stream() -> None:
    """Return from a cancelled turn while its SDK connection is still opening."""
    release = Event()
    closed = Event()

    class DelayedStream(EventStream):
        def close(self) -> None:
            super().close()
            closed.set()

    class DelayedClient(BedrockClient):
        def converse_stream(self, **payload: Any) -> dict[str, Any]:
            assert release.wait(3)
            return super().converse_stream(**payload)

    provider = BedrockProvider("test-model", client=DelayedClient([DelayedStream([])]))
    runtime = AgentRuntime(agent=Agent(name="test"), model_provider=provider)
    try:
        with anyio.fail_after(1):
            result = await runtime.run_turn(TurnRequest(prompt="Hi", budget=TurnBudget(timeout_seconds=0.05)))
        assert result.status == "budget_exceeded"
    finally:
        release.set()
    with anyio.fail_after(1):
        while not closed.is_set():
            await anyio.sleep(0.01)


@pytest.mark.anyio
async def test_bedrock_retries_sdk_event_error_before_output() -> None:
    """Treat Botocore's modeled stream error code as authoritative over its synthetic HTTP 400."""

    class EventStreamError(Exception):
        response = {"Error": {"Code": "throttlingException"}, "ResponseMetadata": {"HTTPStatusCode": 400}}

    class ThrottledStream(EventStream):
        def __iter__(self) -> Iterator[dict[str, Any]]:
            yield {"messageStart": {"role": "assistant"}}
            raise EventStreamError

    throttled = ThrottledStream([])
    final = EventStream([{"messageStart": {"role": "assistant"}}, {"messageStop": {"stopReason": "end_turn"}}])
    client = BedrockClient([throttled, final])
    runtime = AgentRuntime(
        agent=Agent(name="test"),
        model_provider=BedrockProvider("test-model", client=client),
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
    )

    result = await runtime.run_turn(TurnRequest(prompt="Hi"))

    assert result.status == "completed"
    assert len(client.requests) == 2 and throttled.closed and final.closed


@pytest.mark.anyio
@pytest.mark.parametrize("late_input", [False, True], ids=["missing-input", "post-terminal-input"])
async def test_bedrock_rejects_missing_or_late_tool_arguments(late_input: bool) -> None:
    """Require a valid tool input within a block completed before the terminal event."""
    events: list[dict[str, Any]] = [
        {"messageStart": {"role": "assistant"}},
        {"contentBlockStart": {"contentBlockIndex": 0, "start": {"toolUse": {"toolUseId": "id", "name": "lookup"}}}},
    ]
    terminal = {"messageStop": {"stopReason": "tool_use"}}
    if late_input:
        events.extend(
            [terminal, {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"toolUse": {"input": "{}"}}}}]
        )
    events.append({"contentBlockStop": {"contentBlockIndex": 0}})
    if not late_input:
        events.append(terminal)

    called = False

    async def lookup() -> None:
        nonlocal called
        called = True

    stream = EventStream(events)
    runtime = AgentRuntime(
        agent=Agent(name="test", tools=(Tool(lookup),)),
        model_provider=BedrockProvider("test-model", client=BedrockClient([stream])),
    )
    result = await runtime.run_turn(TurnRequest(prompt="Hi"))

    assert result.status == "error"
    assert stream.closed and not called


@pytest.mark.anyio
async def test_bedrock_transcript_reuse_does_not_mutate_cached_blocks() -> None:
    """Merged tool results keep their size on every step and match a new provider's transcript."""
    redacted = {"reasoningContent": {"redactedContent": b"opaque"}}

    def tool_round(*skus: str) -> EventStream:
        events: list[dict[str, Any]] = [
            {"messageStart": {"role": "assistant"}},
            {"contentBlockDelta": {"contentBlockIndex": 0, "delta": redacted}},
            {"contentBlockStop": {"contentBlockIndex": 0}},
        ]
        for index, sku in enumerate(skus, start=1):
            start = {"toolUse": {"toolUseId": f"id-{sku}", "name": "lookup"}}
            arguments = {"toolUse": {"input": encode_json({"sku": sku})}}
            events.extend(
                [
                    {"contentBlockStart": {"contentBlockIndex": index, "start": start}},
                    {"contentBlockDelta": {"contentBlockIndex": index, "delta": arguments}},
                    {"contentBlockStop": {"contentBlockIndex": index}},
                ]
            )
        events.append({"messageStop": {"stopReason": "tool_use"}})
        return EventStream(events)

    def final() -> EventStream:
        return EventStream(
            [
                {"messageStart": {"role": "assistant"}},
                {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"text": "Done"}}},
                {"contentBlockStop": {"contentBlockIndex": 0}},
                {"messageStop": {"stopReason": "end_turn"}},
            ]
        )

    async def lookup(sku: str) -> dict[str, str]:
        return {"sku": sku}

    history = (
        AgentMessage(role="user", content="Check A and B"),
        AgentMessage(
            role="assistant",
            tool_calls=tuple(ToolCall(id=f"id-{sku}", name="lookup", arguments={"sku": sku}) for sku in "AB"),
        ),
        *(
            AgentMessage(
                role="tool",
                tool_call_id=f"id-{sku}",
                tool_result=ToolResult(call_id=f"id-{sku}", name="lookup", output={"sku": sku}),
            )
            for sku in "AB"
        ),
        AgentMessage(role="assistant", content="Both are stocked."),
    )
    client = BedrockClient([tool_round("C", "D"), tool_round("E", "F"), final()])
    runtime = AgentRuntime(
        agent=Agent(name="test", tools=(Tool(lookup),)),
        model_provider=BedrockProvider("test-model", client=client, replay_scope="fixture"),
    )
    result = await runtime.run_turn(TurnRequest(prompt="Check C through F", messages=history))

    assert result.status == "completed"
    assert len(client.requests) == 3
    rounds = [["id-A", "id-B"], ["id-C", "id-D"], ["id-E", "id-F"]]
    for step, request in enumerate(client.requests, start=1):
        merged = [
            [block["toolResult"]["toolUseId"] for block in message["content"]]
            for message in request["messages"]
            if "toolResult" in message["content"][0]
        ]
        assert merged == rounds[:step]
    replayed = [message["content"][0] for message in client.requests[2]["messages"][5::2]]
    assert replayed == [redacted, redacted]
    transcripts = [
        result.messages[:index]
        for index in range(len(history), len(result.messages))
        if result.messages[index].role == "assistant"
    ]
    assert len(transcripts) == 3
    for request, transcript in zip(client.requests, transcripts, strict=True):
        fresh = BedrockClient([final()])
        async for _ in BedrockProvider("test-model", client=fresh, replay_scope="fixture").stream_chat(
            transcript, (), ""
        ):
            pass
        assert request["messages"] == fresh.requests[0]["messages"]


@pytest.mark.anyio
async def test_bedrock_replayed_reasoning_is_decoded_once_and_never_extended() -> None:
    """A replayed assistant message merged with its neighbour sends the same blocks on every step."""
    opaque = b"opaque reasoning"
    replay = ProviderReplay(
        provider_key="aws.bedrock:::fixture",
        model="test-model",
        state={
            "content": [
                {"reasoningContent": {"redactedContent": b64encode(opaque).decode("ascii")}},
                {"text": "Checking."},
            ]
        },
    )
    history = (
        AgentMessage(role="user", content="Check A"),
        AgentMessage(role="assistant", content="Checking.", provider_replay=replay),
        AgentMessage(role="assistant", content="A is stocked."),
        AgentMessage(role="user", content="Thanks"),
    )
    streams = [
        EventStream(
            [
                {"messageStart": {"role": "assistant"}},
                {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"text": "Done"}}},
                {"contentBlockStop": {"contentBlockIndex": 0}},
                {"messageStop": {"stopReason": "end_turn"}},
            ]
        )
        for _ in range(4)
    ]
    client = BedrockClient(streams[:3])
    provider = BedrockProvider("test-model", client=client, replay_scope="fixture")
    decoded: list[bytes] = []

    def counting_decode(value: str, *, validate: bool = False) -> bytes:
        decoded.append(b64decode(value, validate=validate))
        return decoded[-1]

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("vertebra.agent.providers.bedrock.b64decode", counting_decode)
        for _ in range(3):
            async for _ in provider.stream_chat(history, (), ""):
                pass

    fresh = BedrockClient(streams[3:])
    async for _ in BedrockProvider("test-model", client=fresh, replay_scope="fixture").stream_chat(history, (), ""):
        pass
    merged = [
        {"reasoningContent": {"redactedContent": opaque}},
        {"text": "Checking."},
        {"text": "A is stocked."},
    ]
    assert decoded == [opaque]
    for request in client.requests:
        assert request["messages"] == fresh.requests[0]["messages"]
        assert request["messages"][1] == {"role": "assistant", "content": merged}
