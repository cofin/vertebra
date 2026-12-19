"""Ollama provider correlation, keyless auth, and transport limit tests."""

from collections.abc import Sequence
from typing import Any

import pytest

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.schema import ToolCall, ToolResult
from vertebra.agent.providers.ollama import OllamaProvider
from vertebra.utils.serializers import decode_json


class _FakeSummary:
    usage = (3, 2, 0, 0, None)
    cost_usd = None
    complete = True
    finish_reason = "stop"
    response_model = "llama3"
    tool_calls: list[Any] = []
    replay = None
    continuation_token = None


class _FakeBatch:
    def __init__(self) -> None:
        self.deltas = [("delta", "ok")]
        self.first = True
        self.summary = _FakeSummary()


class _FakeStream:
    def __init__(self) -> None:
        self._done = False
        self.closed = False

    async def next_batch(self) -> _FakeBatch:
        self._done = True
        return _FakeBatch()

    def close(self) -> None:
        self.closed = True


class _CapturingClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def provider_stream(self, url: str, **kwargs: Any) -> _FakeStream:
        self.calls.append({"url": url, **kwargs})
        return _FakeStream()

    def close(self) -> None:
        self.closed = True


async def test_ollama_correlates_named_tool_results_and_enforces_ids_and_limits() -> None:
    """Reject missing/blank tool_call_id before I/O, correlate names by call ID, and forward limits outside body."""
    client = _CapturingClient()
    async with OllamaProvider(
        "llama3",
        base_url="http://127.0.0.1:11434",
        client=client,  # type: ignore[arg-type]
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
