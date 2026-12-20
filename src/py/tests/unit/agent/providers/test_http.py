"""Native provider transport, stream framing, and batch delivery tests."""

import asyncio
from collections.abc import AsyncGenerator, Sequence
from typing import Any, cast

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra.agent import Agent, AgentRuntime, TurnRequest
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._http import (
    RETRYABLE_PROVIDER_STATUS_CODES,
    ProviderTransport,
    stream_batches,
)
from vertebra.agent.providers._stream import BatchStreamMixin
from vertebra.agent.providers.chat import OpenAICompatibleProvider
from vertebra.agent.providers.ollama import OllamaProvider
from vertebra.agent.providers.types import ServiceTier
from vertebra.agent.runtime import BatchedModelProvider, GenerationOptions, ModelDelta, RetryPolicy
from vertebra.utils.http_client import (
    AsyncHttpClient,
    HttpClientError,
    HttpPoolTimeoutError,
    ProviderHttpError,
    ProviderStreamError,
)
from vertebra.utils.serializers import encode_json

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
        with pytest.raises(ProviderHttpError) as error:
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


@pytest.mark.parametrize(
    ("status_code", "expected"),
    [
        (408, True),
        (429, True),
        (500, True),
        (502, True),
        (503, True),
        (504, True),
        (529, True),
        (400, False),
        (401, False),
        (404, False),
    ],
)
async def test_provider_http_529_classification_and_request_json(status_code: int, expected: bool) -> None:
    """Classify HTTP 529 and retryable status codes on provider_stream and ProviderTransport.request_json."""
    assert (status_code in RETRYABLE_PROVIDER_STATUS_CODES) is expected
    assert 529 in RETRYABLE_PROVIDER_STATUS_CODES

    def handle(request: WireRequest) -> WireResponse:
        if request.target == "/stream-529":
            return WireResponse(status=529, chunks=(b"overloaded upstream body",))
        if request.target == "/json-529":
            return WireResponse(status=529, chunks=(b"secret upstream error",))
        if request.target == "/json-list":
            return WireResponse(status=200, chunks=(b"[1, 2, 3]",))
        if request.target == "/redirect":
            return WireResponse(status=302, headers=(("location", "https://example.invalid/"),), chunks=(b"{}",))
        if request.target == "/json-ok":
            assert request.method == "POST"
            assert request.header("content-type") == "application/json"
            assert request.header("x-api-key") == "test-token-placeholder"
            return WireResponse(status=200, chunks=(b'{"id":"int-1","status":"in_progress"}',))
        return WireResponse(status=200, chunks=(b'{"ok":true}',))

    async with WireServer(handle) as server:
        transport = ProviderTransport()
        try:
            stream = transport.open(f"{server.url}/stream-529", headers={}, payload={}, dialect="openai_chat")
            with pytest.raises(ProviderHttpError) as stream_error:
                await stream.next_batch()
            assert stream_error.value.status_code == 529
            assert "overloaded" not in str(stream_error.value)

            with pytest.raises(ProviderHttpError) as json_error:
                await transport.request_json("GET", f"{server.url}/json-529", headers={})
            assert json_error.value.status_code == 529
            assert "secret" not in str(json_error.value)
            assert getattr(json_error.value, "body", None) == b"secret upstream error"
            assert getattr(json_error.value, "detail", None) == "secret upstream error"

            with pytest.raises(ProviderHttpError) as redirect_error:
                await transport.request_json("GET", f"{server.url}/redirect", headers={})
            assert redirect_error.value.status_code == 302

            with pytest.raises(ValueError, match="Expected JSON object"):
                await transport.request_json("GET", f"{server.url}/json-list", headers={})

            decoded = await transport.request_json(
                "POST",
                f"{server.url}/json-ok",
                headers={"x-api-key": "test-token-placeholder"},
                payload={"stream": False},
            )
            assert decoded == {"id": "int-1", "status": "in_progress"}
        finally:
            await transport.aclose()


@pytest.mark.parametrize(
    ("generation_options", "service_tier"),
    [
        (None, None),
        (GenerationOptions(temperature=0.2), None),
        (None, "priority"),
        (GenerationOptions(temperature=0.5, max_tokens=32), "flex"),
    ],
)
async def test_batch_stream_mixin_forwards_options_and_keeps_legacy_compatibility(
    generation_options: GenerationOptions | None,
    service_tier: ServiceTier | None,
) -> None:
    """Forward non-None generation_options and service_tier while keeping 4-arg subclasses working."""

    class _FourArgProvider(BatchStreamMixin):
        async def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncGenerator[Sequence[ModelDelta]]:
            yield [ModelDelta(event_type="delta", text="legacy")]

    class _CapableProvider(BatchStreamMixin):
        def __init__(self) -> None:
            self.seen: tuple[GenerationOptions | None, ServiceTier | None] | None = None

        async def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
            generation_options: GenerationOptions | None = None,
            service_tier: ServiceTier | None = None,
        ) -> AsyncGenerator[Sequence[ModelDelta]]:
            self.seen = (generation_options, service_tier)
            yield [ModelDelta(event_type="delta", text="modern")]

    legacy_events = [
        event async for event in _FourArgProvider().stream_chat((AgentMessage(role="user", content="hi"),), (), "")
    ]
    assert [event.text for event in legacy_events] == ["legacy"]

    capable = _CapableProvider()
    modern_events = [
        event
        async for event in capable.stream_chat(
            (AgentMessage(role="user", content="hi"),),
            (),
            "",
            generation_options=generation_options,
            service_tier=service_tier,
        )
    ]
    assert [event.text for event in modern_events] == ["modern"]
    assert capable.seen == (generation_options, service_tier)


async def test_t01_provider_transport_limits_forwarding_error_detail_and_context_manager() -> None:
    """Validate transport limits, forward options, preserve ProviderHttpError detail, and keep borrowed client open."""
    for bad_int in (0, -1, True, False):
        with pytest.raises(ValueError):
            ProviderTransport(max_frame_bytes=bad_int)
        with pytest.raises(ValueError):
            ProviderTransport(max_buffered_bytes=bad_int)
        with pytest.raises(ValueError):
            ProviderTransport(max_hops=bad_int)
    for bad_timeout in (0, -0.5, True, False, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            ProviderTransport(timeout_s=bad_timeout)

    captured_stream: list[dict[str, Any]] = []
    captured_req: list[dict[str, Any]] = []

    class _FakeResponse:
        def __init__(self, status: int, content: bytes) -> None:
            self.status = status
            self.content = content

    class _FakeClient:
        closed = False

        def provider_stream(self, url: str, **kwargs: Any) -> Any:
            captured_stream.append({"url": url, **kwargs})
            return object()

        async def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            captured_req.append({"method": method, "url": url, **kwargs})
            if url.endswith("/err"):
                return _FakeResponse(503, b"upstream unavailable detail")
            return _FakeResponse(200, b'{"ok":true}')

        def close(self) -> None:
            self.closed = True

    fake = _FakeClient()
    async with ProviderTransport(
        fake,  # type: ignore[arg-type]
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=2.5,
        max_hops=5,
    ) as transport:
        assert transport.max_hops == 5
        transport.open("https://example.test/chat", headers={}, payload={"a": 1}, dialect="openai_chat")
        assert captured_stream[-1]["max_frame_bytes"] == 4096
        assert captured_stream[-1]["max_buffered_bytes"] == 8192
        assert captured_stream[-1]["timeout_s"] == 2.5

        assert await transport.request_json("GET", "https://example.test/ok", headers={}) == {"ok": True}
        assert captured_req[-1]["timeout_s"] == 2.5
        assert await transport.request_json("GET", "https://example.test/ok", headers={}, timeout_s=1.0) == {"ok": True}
        assert captured_req[-1]["timeout_s"] == 1.0

        with pytest.raises(ProviderHttpError) as err:
            await transport.request_json("GET", "https://example.test/err", headers={})
        assert err.value.status_code == 503
        assert "upstream unavailable" not in str(err.value)
        assert getattr(err.value, "body", None) == b"upstream unavailable detail"
        assert getattr(err.value, "detail", None) == "upstream unavailable detail"

    await transport.aclose()
    assert not fake.closed


class _FakeToolCall:
    def __init__(self, call_id: str, name: str, arguments: bytes) -> None:
        self.call_id = call_id
        self.name = name
        self.arguments = arguments


class _FakeSummary:
    def __init__(
        self,
        *,
        usage: tuple[int, int, int, int, int | None] | None = (1, 2, 0, 0, None),
        cost_usd: float | None = None,
        complete: bool = True,
        finish_reason: str | None = "stop",
        response_model: str | None = "m1",
        tool_calls: list[_FakeToolCall] | None = None,
        replay: bytes | None = None,
        continuation_token: str | None = None,
    ) -> None:
        self.usage = usage
        self.cost_usd = cost_usd
        self.complete = complete
        self.finish_reason = finish_reason
        self.response_model = response_model
        self.tool_calls = tool_calls or []
        self.replay = replay
        self.continuation_token = continuation_token


class _FakeBatch:
    def __init__(
        self,
        deltas: list[tuple[str, str]],
        *,
        first: bool = False,
        summary: _FakeSummary | None = None,
    ) -> None:
        self.deltas = deltas
        self.first = first
        self.summary = summary


class _ScriptedStream:
    def __init__(self, batches: Sequence[_FakeBatch]) -> None:
        self._batches = list(batches)
        self.close_count = 0

    async def next_batch(self) -> _FakeBatch:
        return self._batches.pop(0)

    def close(self) -> None:
        self.close_count += 1


async def test_t02_stream_batches_max_hops_accounting_and_single_close() -> None:
    """Enforce max_hops, independent cache-write/cost summing, zero preservation, and single close per stream."""
    hop1 = _ScriptedStream(
        [
            _FakeBatch(
                [("delta", "part1")],
                first=True,
                summary=_FakeSummary(
                    usage=(10, 5, 1, 2, 3),
                    cost_usd=0.0,
                    response_model="m-hop1",
                    finish_reason="continue",
                    tool_calls=[_FakeToolCall("c1", "t1", b'{"x":1}')],
                    replay=b'{"p":[1]}',
                    continuation_token="tok-2",
                ),
            )
        ]
    )
    hop2 = _ScriptedStream(
        [
            _FakeBatch(
                [("delta", "part2")],
                first=True,
                summary=_FakeSummary(
                    usage=(4, 6, 0, 1, 7),
                    cost_usd=0.0,
                    response_model="m-hop2",
                    finish_reason="stop",
                    tool_calls=[_FakeToolCall("c2", "t2", b'{"y":2}')],
                    replay=b'{"p":[2]}',
                ),
            )
        ]
    )
    opened: list[str] = []

    def next_hop(token: str) -> Any:
        opened.append(token)
        return hop2

    batches = [
        batch
        async for batch in stream_batches(
            hop1,  # type: ignore[arg-type]
            "incomplete",
            ModelDelta,
            next_hop=next_hop,
            merge_replay=lambda items: {"p": [x for item in items for x in item["p"]]},
            max_hops=2,
        )
    ]
    assert opened == ["tok-2"]
    assert hop1.close_count == 1
    assert hop2.close_count == 1
    flat = [d for b in batches for d in b]
    assert sum(1 for d in flat if d.raw_started) == 1
    usage_delta = next(d for d in flat if d.event_type == "usage" and not d.raw_started)
    assert usage_delta.usage is not None
    assert usage_delta.usage.input_tokens == 14
    assert usage_delta.usage.output_tokens == 11
    assert usage_delta.usage.thought_tokens == 1
    assert usage_delta.usage.cached_input_tokens == 3
    assert usage_delta.usage.cache_write_input_tokens == 10
    assert usage_delta.cost_usd == 0.0
    assert usage_delta.response_model == "m-hop2"
    assert usage_delta.finish_reason == "stop"
    assert usage_delta.provider_metadata == {"p": [1, 2]}
    assert [d.call_id for d in flat if d.event_type == "tool_call"] == ["c1", "c2"]

    exhaust_1 = _ScriptedStream(
        [
            _FakeBatch(
                [("delta", "a")],
                first=True,
                summary=_FakeSummary(tool_calls=[_FakeToolCall("c1", "t", b"{}")], continuation_token="t2"),
            )
        ]
    )
    exhaust_2 = _ScriptedStream(
        [
            _FakeBatch(
                [("delta", "b")],
                first=True,
                summary=_FakeSummary(tool_calls=[_FakeToolCall("c2", "t", b"{}")], continuation_token="t3"),
            )
        ]
    )
    exhaust_tokens: list[str] = []
    emitted: list[ModelDelta] = []

    def _record_and_return_exhaust(tok: str) -> Any:
        exhaust_tokens.append(tok)
        return exhaust_2

    with pytest.raises(ValueError, match="max_hops=2"):
        async for batch in stream_batches(
            cast("Any", exhaust_1),
            "incomplete",
            ModelDelta,
            next_hop=_record_and_return_exhaust,
            max_hops=2,
        ):
            emitted.extend(batch)
    assert exhaust_tokens == ["t2"]
    assert exhaust_1.close_count == 1
    assert exhaust_2.close_count == 1
    assert not any(d.event_type == "tool_call" for d in emitted)

    partial_1 = _ScriptedStream(
        [_FakeBatch([], first=True, summary=_FakeSummary(usage=(1, 1, 0, 0, 5), cost_usd=0.01, continuation_token="n"))]
    )
    partial_2 = _ScriptedStream(
        [_FakeBatch([], first=True, summary=_FakeSummary(usage=(2, 2, 0, 0, None), cost_usd=0.02))]
    )
    p_batches = [
        b
        async for b in stream_batches(
            cast("Any", partial_1),
            "incomplete",
            ModelDelta,
            next_hop=lambda _: cast("Any", partial_2),
            max_hops=2,
        )
    ]
    p_usage = next(d for b in p_batches for d in b if d.event_type == "usage" and not d.raw_started)
    assert p_usage.usage is not None
    assert p_usage.usage.cache_write_input_tokens is None
    assert p_usage.cost_usd == pytest.approx(0.03)

    missing_1 = _ScriptedStream(
        [_FakeBatch([], first=True, summary=_FakeSummary(usage=None, cost_usd=0.01, continuation_token="n"))]
    )
    missing_2 = _ScriptedStream(
        [_FakeBatch([], first=True, summary=_FakeSummary(usage=(2, 2, 0, 0, 1), cost_usd=None))]
    )
    m_batches = [
        b
        async for b in stream_batches(
            cast("Any", missing_1),
            "incomplete",
            ModelDelta,
            next_hop=lambda _: cast("Any", missing_2),
            max_hops=2,
        )
    ]
    m_usage = next(d for b in m_batches for d in b if d.event_type == "usage" and not d.raw_started)
    assert m_usage.usage is None
    assert m_usage.cost_usd is None

    fail_open = _ScriptedStream([_FakeBatch([], first=True, summary=_FakeSummary(continuation_token="boom"))])
    with pytest.raises(RuntimeError, match="open failed"):
        async for _ in stream_batches(
            cast("Any", fail_open),
            "incomplete",
            ModelDelta,
            next_hop=lambda _: (_ for _ in ()).throw(RuntimeError("open failed")),
            max_hops=2,
        ):
            pass
    assert fail_open.close_count == 1


async def test_provider_transport_lazy_client_init_thread_safe() -> None:
    """Concurrent threads calling ProviderTransport._ensure_client initialize exactly one client."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    transport = ProviderTransport()
    barrier = threading.Barrier(4)

    def _worker() -> Any:
        barrier.wait()
        return transport._ensure_client()

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            clients = [fut.result() for fut in [pool.submit(_worker) for _ in range(4)]]
        assert len({id(c) for c in clients}) == 1
    finally:
        await transport.aclose()
