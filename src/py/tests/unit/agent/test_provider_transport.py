"""Native provider transport, stream framing, and batch delivery tests."""

import asyncio
from typing import Any

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra.agent import Agent, AgentRuntime, TurnRequest
from vertebra.agent.agents import AgentMessage
from vertebra.agent.providers._http import ProviderTransport
from vertebra.agent.providers.chat import OpenAICompatibleProvider
from vertebra.agent.providers.ollama import OllamaProvider
from vertebra.agent.runtime import BatchedModelProvider, RetryPolicy
from vertebra.utils.http_client import (
    AsyncHttpClient,
    HttpClientError,
    HttpPoolTimeoutError,
    ProviderHTTPError,
    ProviderStreamError,
)
from vertebra.utils.serializers import encode_json

pytestmark = pytest.mark.anyio

_SSE = (("Content-Type", "text/event-stream"),)


def _chat_frame(text: str, reason: str | None = None) -> bytes:
    frame = {"choices": [{"index": 0, "delta": {"content": text}, "finish_reason": reason}]}
    return f"data: {encode_json(frame)}\n\n".encode()


async def test_provider_transport_decodes_events_and_preserves_injected_client() -> None:
    """Join SSE data lines and leave an injected client under caller ownership."""

    def handle(request: WireRequest) -> WireResponse:
        assert request.method == "POST"
        assert request.header("content-type") == "application/json"
        assert request.body == b'{"model":"fixture"}'
        return WireResponse(
            headers=_SSE,
            chunks=(
                b': keepalive\r\nevent: stream\r\ndata: {"value":\r\ndata: 42}\r\n\r\ndata: [DONE]\n\n',
                b"data: incomplete terminal should be ignored",
            ),
        )

    async with WireServer(handle) as server:
        client = AsyncHttpClient(trust_env=False)
        stream = await client.stream(
            "POST", f"{server.url}/chat", headers={"Content-Type": "application/json"}, body=b'{"model":"fixture"}'
        )
        events: list[tuple[str | None, str]] = []
        while (batch := await stream.next_events()) is not None:
            events.extend(batch)
        transport = ProviderTransport(client)
        await transport.aclose()
    assert events == [("stream", '{"value":\n42}'), (None, "[DONE]")]
    assert not client.closed


async def test_provider_stream_http_error_is_redacted() -> None:
    """Expose retryable status without including raw response or URL data."""
    async with WireServer(lambda _: WireResponse(status=429, chunks=(b"private provider response",))) as server:
        transport = ProviderTransport(AsyncHttpClient(trust_env=False))
        stream = transport.open(f"{server.url}/chat?key=secret", headers={}, payload={}, dialect="openai_chat")
        with pytest.raises(ProviderHTTPError) as error:
            await stream.next_batch()
    assert error.value.status_code == 429
    assert str(error.value) == "Model provider returned HTTP 429"


async def test_provider_stream_handles_split_line_endings_and_utf8() -> None:
    """Handle fragmented UTF-8 and distinguish CRLF from an empty event separator."""
    chunks = (b"\xef", b"\xbb\xbfdata: \xc3", b"\xa9\r", b"\ndata: x\r", b"\r\n")
    async with WireServer(lambda _: WireResponse(headers=_SSE, chunks=chunks, delay_s=0.01)) as server:
        stream = await AsyncHttpClient(trust_env=False).stream("GET", server.url)
        events: list[tuple[str | None, str]] = []
        while (batch := await stream.next_events()) is not None:
            events.extend(batch)
    assert events == [(None, "é\nx")]


async def test_provider_stream_oversize_line() -> None:
    """Reject an oversized line while it is still arriving."""
    async with WireServer(lambda _: WireResponse(chunks=(b"data: 01234", b"567890"), hold_open=True)) as server:
        stream = AsyncHttpClient(trust_env=False).provider_stream(
            server.url, headers={}, body=b"{}", dialect="openai_chat", max_frame_bytes=16
        )
        with pytest.raises(ProviderStreamError, match="line exceeds the size limit"):
            while True:
                await stream.next_batch()


async def test_provider_stream_batches_all_ready_deltas() -> None:
    """Deliver every delta that arrived in one network chunk as one batch."""
    body = b"".join(_chat_frame(f"t{index}") for index in range(40))
    terminal = _chat_frame("", "stop") + b"data: [DONE]\n\n"
    async with WireServer(lambda _: WireResponse(headers=_SSE, chunks=(body, terminal), delay_s=0.05)) as server:
        stream = AsyncHttpClient(trust_env=False).provider_stream(
            server.url, headers={}, body=b"{}", dialect="openai_chat", variant="openai"
        )
        first = await stream.next_batch()
        rest = await stream.next_batch()
    assert first.first
    assert len(first) == 40
    assert first.deltas[0] == ("delta", "t0")
    assert rest.summary is not None
    assert rest.summary.complete


async def test_provider_stream_close_on_cancel() -> None:
    """Cancelling the consumer closes the native stream and the upstream connection."""
    async with WireServer(lambda _: WireResponse(headers=_SSE, chunks=(_chat_frame("a"),), hold_open=True)) as server:
        provider = OpenAICompatibleProvider("m", profile="vllm", base_url=server.url, client=AsyncHttpClient())

        async def consume() -> None:
            async for _ in provider.stream_chat((AgentMessage(role="user", content="hi"),), (), ""):
                pass

        task = asyncio.ensure_future(consume())
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await server.wait_disconnect(1.0)


async def test_provider_stream_close_during_pending_batch() -> None:
    """Closing a stream wakes a pending batch with a closed-stream error."""
    async with WireServer(lambda _: WireResponse(headers=_SSE, hold_open=True)) as server:
        stream = AsyncHttpClient(trust_env=False).provider_stream(
            server.url, headers={}, body=b"{}", dialect="openai_chat"
        )
        pending = asyncio.ensure_future(stream.next_batch())
        await asyncio.sleep(0)
        assert not pending.done()
        with pytest.raises(RuntimeError, match="already awaited"):
            stream.next_batch()
        stream.close()
        with pytest.raises(HttpClientError, match="Provider stream is closed"):
            await pending
    assert stream.closed


async def test_provider_stream_pool_exhaustion_is_not_retried() -> None:
    """A pool timeout surfaces once and the runtime does not retry it."""
    async with WireServer(lambda _: WireResponse(headers=_SSE, chunks=(_chat_frame("a"),), hold_open=True)) as server:
        client = AsyncHttpClient(trust_env=False, max_connections=1, pool_timeout_s=0.05)
        held = client.provider_stream(server.url, headers={}, body=b"{}", dialect="openai_chat")
        await held.next_batch()
        provider = OpenAICompatibleProvider("m", profile="vllm", base_url=server.url, client=client)
        runtime = AgentRuntime(Agent(name="pool"), model_provider=provider, retry_policy=RetryPolicy(max_attempts=3))
        response = await runtime.run_turn(TurnRequest(prompt="hi"))
        held.close()
    assert response.status == "error"
    assert len(server.requests) == 1
    assert not AgentRuntime._is_retryable(HttpPoolTimeoutError("x"))


async def test_provider_transport_owns_only_its_client() -> None:
    """Close an internally created client and leave an injected one open."""
    injected = AsyncHttpClient()
    await ProviderTransport(injected).aclose()
    assert not injected.closed
    owned = ProviderTransport()
    owned.open("http://127.0.0.1:9/", headers={}, payload={}, dialect="openai_chat").close()
    client: Any = owned._client
    await owned.aclose()
    assert client.closed


async def test_ollama_runs_batched_through_stream_turn() -> None:
    """The runtime takes the batched path and no batch is empty."""
    lines = [
        encode_json({"message": {"content": "Hel"}}),
        encode_json({"message": {"content": "lo"}}),
        encode_json({"done": True, "done_reason": "stop", "prompt_eval_count": 2, "eval_count": 1}),
    ]
    body = ("\n".join(lines) + "\n").encode()
    async with WireServer(lambda _: WireResponse(chunks=(body,))) as server:
        provider = OllamaProvider("m", base_url=server.url, client=AsyncHttpClient())
        assert isinstance(provider, BatchedModelProvider)
        batches = [
            batch async for batch in provider.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")
        ]
        frames = [
            frame
            async for frame in AgentRuntime(Agent(name="o"), model_provider=provider).stream_turn(
                TurnRequest(prompt="hi")
            )
        ]
    assert all(batches)
    assert batches[0][0].raw_started
    assert [delta.text for batch in batches for delta in batch if delta.event_type == "delta"] == ["Hel", "lo"]
    assert "".join(frame.text for frame in frames if frame.event_type == "delta") == "Hello"
    assert frames[-1].event_type == "done"
