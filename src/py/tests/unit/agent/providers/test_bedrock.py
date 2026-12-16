"""Bedrock ConverseStream provider contract over REST event streams."""

import struct
import zlib
from base64 import b64encode
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import Any

import anyio
import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient
from vertebra.agent import Agent, AgentRuntime, RetryPolicy, Tool, TurnBudget, TurnRequest
from vertebra.agent.agents import AgentMessage, ProviderReplay
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import ToolCall, ToolResult
from vertebra.agent.providers.bedrock import AWSCredentials, BedrockProvider
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

type Event = tuple[str, dict[str, Any]]


def _message(headers: dict[str, str], payload: bytes) -> bytes:
    encoded = b"".join(
        bytes([len(name)]) + name.encode() + b"\x07" + struct.pack(">H", len(value)) + value.encode()
        for name, value in headers.items()
    )
    total = 12 + len(encoded) + len(payload) + 4
    prelude = struct.pack(">II", total, len(encoded))
    prelude += struct.pack(">I", zlib.crc32(prelude))
    body = prelude + encoded + payload
    return body + struct.pack(">I", zlib.crc32(body))


def _event(name: str, payload: dict[str, Any]) -> bytes:
    return _message(
        {":message-type": "event", ":event-type": name, ":content-type": "application/json"},
        encode_json_bytes(payload),
    )


def _exception(name: str) -> bytes:
    return _message({":message-type": "exception", ":exception-type": name}, b'{"message":"retry"}')


def _stream(events: Sequence[Event | bytes], *, hold_open: bool = False) -> WireResponse:
    wire = b"".join(item if isinstance(item, bytes) else _event(*item) for item in events)
    return WireResponse(
        headers=(("content-type", "application/vnd.amazon.eventstream"),),
        chunks=tuple(wire[offset : offset + 17] for offset in range(0, len(wire), 17)) if wire else (),
        hold_open=hold_open,
    )


class _Bedrock:
    """Scripted Bedrock endpoint that records decoded request bodies."""

    def __init__(self, responses: Sequence[WireResponse]) -> None:
        self.responses = list(responses)
        self.requests: list[dict[str, Any]] = []
        self.wire: list[WireRequest] = []

    def __call__(self, request: WireRequest) -> WireResponse:
        self.wire.append(request)
        self.requests.append(decode_json(request.body))
        return self.responses[len(self.requests) - 1]


@asynccontextmanager
async def _endpoint(responses: Sequence[WireResponse]) -> AsyncGenerator[tuple[_Bedrock, WireServer]]:
    bedrock = _Bedrock(responses)
    async with WireServer(bedrock) as server:
        yield bedrock, server


def _provider(server: WireServer, **options: Any) -> BedrockProvider:
    credentials = options.pop("credentials", {"access_key_id": "AKIDEXAMPLE", "secret_access_key": "secret"})
    return BedrockProvider(
        "test-model",
        region="us-east-1",
        endpoint_url=server.url,
        client=AsyncHttpClient(trust_env=False),
        **credentials,
        **options,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("successful", [True, False], ids=["tool-replay", "incomplete"])
async def test_bedrock_uses_terminal_reason_and_replays_signed_content(successful: bool) -> None:
    """Assemble one complete tool call and return its result with the signed reasoning."""
    first = _stream(
        [
            ("messageStart", {"role": "assistant"}),
            ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"reasoningContent": {"text": "encoded thought"}}}),
            ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"reasoningContent": {"signature": "signed"}}}),
            ("contentBlockStop", {"contentBlockIndex": 0}),
            (
                "contentBlockStart",
                {"contentBlockIndex": 1, "start": {"toolUse": {"toolUseId": "id-1", "name": "lookup"}}},
            ),
            ("contentBlockDelta", {"contentBlockIndex": 1, "delta": {"toolUse": {"input": '{"sku":'}}}),
            ("contentBlockDelta", {"contentBlockIndex": 1, "delta": {"toolUse": {"input": '"A"}'}}}),
            ("contentBlockStop", {"contentBlockIndex": 1}),
            ("messageStop", {"stopReason": "tool_use" if successful else "max_tokens"}),
            ("metadata", {"usage": {"inputTokens": 9, "outputTokens": 2, "cacheReadInputTokens": 2}}),
        ]
    )
    final = _stream(
        [
            ("messageStart", {"role": "assistant"}),
            ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "Found"}}),
            ("contentBlockStop", {"contentBlockIndex": 0}),
            ("messageStop", {"stopReason": "end_turn"}),
            ("metadata", {"usage": {"inputTokens": 12, "outputTokens": 1}}),
        ]
    )
    observed: list[str] = []

    async def lookup(sku: str) -> dict[str, int]:
        observed.append(sku)
        return {"quantity": 1}

    async with _endpoint([first, final]) as (bedrock, server):
        runtime = AgentRuntime(
            agent=Agent(name="test", system_instruction="Inspect stock", tools=(Tool(lookup),)),
            model_provider=_provider(server),
        )
        result = await runtime.run_turn(TurnRequest(prompt="Check stock for A"))

    initial = bedrock.requests[0]
    assert "modelId" not in initial
    assert bedrock.wire[0].target == "/model/test-model/converse-stream"
    assert initial["system"] == [{"text": "Inspect stock"}]
    assert initial["toolConfig"]["tools"][0]["toolSpec"]["name"] == "lookup"
    assert result.usage is not None
    if successful:
        assert result.status == "completed"
        assert result.text == "Found"
        assert observed == ["A"]
        assert result.usage.input_tokens == 21 and result.usage.output_tokens == 3
        transcript = bedrock.requests[1]["messages"]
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
        assert not observed and len(bedrock.requests) == 1


@pytest.mark.anyio
async def test_bedrock_deadline_closes_late_stream() -> None:
    """A turn deadline drops the stalled connection at once."""
    async with _endpoint([_stream([], hold_open=True)]) as (_, server):
        runtime = AgentRuntime(agent=Agent(name="test"), model_provider=_provider(server))
        with anyio.fail_after(1):
            result = await runtime.run_turn(TurnRequest(prompt="Hi", budget=TurnBudget(timeout_seconds=0.05)))
        assert result.status == "budget_exceeded"
        await server.wait_disconnect(1.0)
    assert anyio.to_thread.current_default_thread_limiter().borrowed_tokens == 0


@pytest.mark.anyio
async def test_bedrock_retries_sdk_event_error_before_output() -> None:
    """A modeled throttling exception before any output retries as HTTP 429."""
    throttled = _stream([("messageStart", {"role": "assistant"}), _exception("throttlingException")])
    final = _stream([("messageStart", {"role": "assistant"}), ("messageStop", {"stopReason": "end_turn"})])
    async with _endpoint([throttled, final]) as (bedrock, server):
        runtime = AgentRuntime(
            agent=Agent(name="test"),
            model_provider=_provider(server),
            retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
        )
        result = await runtime.run_turn(TurnRequest(prompt="Hi"))

    assert result.status == "completed"
    assert len(bedrock.requests) == 2


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("status", "error_type", "attempts"),
    [(403, "AccessDeniedException", 1), (400, "ThrottlingException:http://internal.amazon.com/", 2)],
)
async def test_bedrock_http_error_type_maps_retry_status(status: int, error_type: str, attempts: int) -> None:
    """The modeled error type overrides the HTTP status for retry decisions."""
    error = WireResponse(status=status, headers=(("x-amzn-errortype", error_type),), chunks=(b"{}",))
    final = _stream([("messageStart", {"role": "assistant"}), ("messageStop", {"stopReason": "end_turn"})])
    async with _endpoint([error, final]) as (bedrock, server):
        runtime = AgentRuntime(
            agent=Agent(name="test"),
            model_provider=_provider(server),
            retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
        )
        result = await runtime.run_turn(TurnRequest(prompt="Hi"))
    assert len(bedrock.requests) == attempts
    assert result.status == ("error" if attempts == 1 else "completed")


@pytest.mark.anyio
@pytest.mark.parametrize("late_input", [False, True], ids=["missing-input", "post-terminal-input"])
async def test_bedrock_rejects_missing_or_late_tool_arguments(late_input: bool) -> None:
    """Require a valid tool input within a block completed before the terminal event."""
    events: list[Event] = [
        ("messageStart", {"role": "assistant"}),
        ("contentBlockStart", {"contentBlockIndex": 0, "start": {"toolUse": {"toolUseId": "id", "name": "lookup"}}}),
    ]
    terminal: Event = ("messageStop", {"stopReason": "tool_use"})
    if late_input:
        events.extend(
            [terminal, ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"toolUse": {"input": "{}"}}})]
        )
    events.append(("contentBlockStop", {"contentBlockIndex": 0}))
    if not late_input:
        events.append(terminal)
    called = False

    async def lookup() -> None:
        nonlocal called
        called = True

    async with _endpoint([_stream(events)]) as (_, server):
        runtime = AgentRuntime(agent=Agent(name="test", tools=(Tool(lookup),)), model_provider=_provider(server))
        result = await runtime.run_turn(TurnRequest(prompt="Hi"))

    assert result.status == "error"
    assert not called


def _final() -> WireResponse:
    return _stream(
        [
            ("messageStart", {"role": "assistant"}),
            ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "Done"}}),
            ("contentBlockStop", {"contentBlockIndex": 0}),
            ("messageStop", {"stopReason": "end_turn"}),
        ]
    )


@pytest.mark.anyio
async def test_bedrock_transcript_reuse_does_not_mutate_cached_blocks() -> None:
    """Merged tool results keep their size on every step and match a new provider's transcript."""
    redacted = {"reasoningContent": {"redactedContent": b64encode(b"opaque").decode("ascii")}}

    def tool_round(*skus: str) -> WireResponse:
        events: list[Event] = [
            ("messageStart", {"role": "assistant"}),
            ("contentBlockDelta", {"contentBlockIndex": 0, "delta": redacted}),
            ("contentBlockStop", {"contentBlockIndex": 0}),
        ]
        for index, sku in enumerate(skus, start=1):
            start = {"toolUse": {"toolUseId": f"id-{sku}", "name": "lookup"}}
            arguments = {"toolUse": {"input": encode_json({"sku": sku})}}
            events.extend(
                [
                    ("contentBlockStart", {"contentBlockIndex": index, "start": start}),
                    ("contentBlockDelta", {"contentBlockIndex": index, "delta": arguments}),
                    ("contentBlockStop", {"contentBlockIndex": index}),
                ]
            )
        events.append(("messageStop", {"stopReason": "tool_use"}))
        return _stream(events)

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
    responses = [tool_round("C", "D"), tool_round("E", "F"), _final(), _final(), _final(), _final()]
    async with _endpoint(responses) as (bedrock, server):
        runtime = AgentRuntime(
            agent=Agent(name="test", tools=(Tool(lookup),)),
            model_provider=_provider(server, replay_scope="fixture"),
        )
        result = await runtime.run_turn(TurnRequest(prompt="Check C through F", messages=history))
        transcripts = [
            result.messages[:index]
            for index in range(len(history), len(result.messages))
            if result.messages[index].role == "assistant"
        ]
        for transcript in transcripts:
            async for _ in _provider(server, replay_scope="fixture").stream_chat(transcript, (), ""):
                pass

    assert result.status == "completed"
    assert len(transcripts) == 3
    turn, fresh = bedrock.requests[:3], bedrock.requests[3:]
    rounds = [["id-A", "id-B"], ["id-C", "id-D"], ["id-E", "id-F"]]
    for step, request in enumerate(turn, start=1):
        merged = [
            [block["toolResult"]["toolUseId"] for block in message["content"]]
            for message in request["messages"]
            if "toolResult" in message["content"][0]
        ]
        assert merged == rounds[:step]
    assert [message["content"][0] for message in turn[2]["messages"][5::2]] == [redacted, redacted]
    for request, rebuilt in zip(turn, fresh, strict=True):
        assert request["messages"] == rebuilt["messages"]


@pytest.mark.anyio
async def test_bedrock_replay_sends_redacted_content_unchanged() -> None:
    """A replayed assistant message merged with its neighbour sends the same blocks on every step."""
    encoded = b64encode(b"opaque reasoning").decode("ascii")
    state = {"content": [{"reasoningContent": {"redactedContent": encoded}}, {"text": "Checking."}]}
    async with _endpoint([_final() for _ in range(3)]) as (bedrock, server):
        provider = _provider(server, replay_scope="fixture")
        history = (
            AgentMessage(role="user", content="Check A"),
            AgentMessage(
                role="assistant",
                content="Checking.",
                provider_replay=ProviderReplay(provider_key=provider.replay_key, model="test-model", state=state),
            ),
            AgentMessage(role="assistant", content="A is stocked."),
            AgentMessage(role="user", content="Thanks"),
        )
        for _ in range(3):
            async for _ in provider.stream_chat(history, (), ""):
                pass
    merged = [{"reasoningContent": {"redactedContent": encoded}}, {"text": "Checking."}, {"text": "A is stocked."}]
    for request in bedrock.requests:
        assert request["messages"][1] == {"role": "assistant", "content": merged}


@pytest.mark.anyio
async def test_bedrock_signs_requests_with_sigv4() -> None:
    """Constructor keys sign each request with SigV4 for the bedrock service."""
    async with _endpoint([_final()]) as (bedrock, server):
        provider = _provider(
            server,
            credentials={"access_key_id": "AKIDEXAMPLE", "secret_access_key": "secret", "session_token": "token"},
        )
        async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
            pass
    request = bedrock.wire[0]
    authorization = request.header("authorization") or ""
    assert authorization.startswith("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/")
    assert "/us-east-1/bedrock/aws4_request" in authorization
    assert request.header("x-amz-date") is not None
    assert request.header("x-amz-security-token") == "token"
    assert request.target == "/model/test-model/converse-stream"


@pytest.mark.anyio
async def test_bedrock_bearer_api_key_skips_signature() -> None:
    """A Bedrock API key is sent as a bearer token without a signature."""
    async with _endpoint([_final()]) as (bedrock, server):
        provider = _provider(server, credentials={"api_key": "bedrock-key"})
        async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
            pass
    assert bedrock.wire[0].header("authorization") == "Bearer bedrock-key"
    assert bedrock.wire[0].header("x-amz-date") is None


@pytest.mark.anyio
async def test_bedrock_credentials_provider_is_awaited_per_request() -> None:
    """An async credentials provider runs before each request."""
    calls: list[int] = []

    async def credentials() -> AWSCredentials:
        calls.append(len(calls))
        return AWSCredentials(access_key_id=f"AKID{len(calls)}", secret_access_key="secret")

    async with _endpoint([_final(), _final()]) as (bedrock, server):
        provider = _provider(server, credentials={"credentials_provider": credentials})
        for _ in range(2):
            async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
                pass
    assert calls == [0, 1]
    assert [request.header("authorization") or "" for request in bedrock.wire][1].startswith(
        "AWS4-HMAC-SHA256 Credential=AKID2/"
    )


@pytest.mark.parametrize(
    "options",
    [
        {"api_key": "key", "access_key_id": "AKID", "secret_access_key": "secret"},
        {"api_key": "key", "credentials_provider": lambda: AWSCredentials(access_key_id="a", secret_access_key="b")},
    ],
)
def test_bedrock_requires_one_credential_source(options: dict[str, Any]) -> None:
    """Explicit credential sources are mutually exclusive."""
    with pytest.raises(ValueError, match="Use one Bedrock credential source"):
        BedrockProvider("test-model", region="us-east-1", **options)


@pytest.mark.anyio
async def test_bedrock_without_credentials_raises_before_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """No credential source fails before any request is sent."""
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_BEARER_TOKEN_BEDROCK"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr("vertebra.agent.providers.bedrock.import_optional", lambda name: None)
    async with _endpoint([_final()]) as (bedrock, server):
        provider = _provider(server, credentials={})
        with pytest.raises(ValueError, match="requires AWS credentials"):
            async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
                pass
    assert bedrock.requests == []


@pytest.mark.parametrize("env_var", ["AWS_REGION", "AWS_DEFAULT_REGION"])
def test_bedrock_replay_key_matches_explicit_and_env_region(
    monkeypatch: pytest.MonkeyPatch,
    env_var: str,
) -> None:
    """Environment-derived and explicit regions produce identical replay keys."""
    for name in ("AWS_REGION", "AWS_DEFAULT_REGION"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(env_var, "us-west-2")
    env_provider = BedrockProvider("test-model", api_key="test-token-placeholder", replay_scope="fixture")
    explicit_provider = BedrockProvider(
        "test-model", region="us-west-2", api_key="test-token-placeholder", replay_scope="fixture"
    )
    assert env_provider.region == "us-west-2"
    assert env_provider.replay_key == explicit_provider.replay_key


def test_bedrock_requires_region_eagerly(monkeypatch: pytest.MonkeyPatch) -> None:
    """Constructing BedrockProvider without an explicit or environment region fails immediately."""
    for name in ("AWS_REGION", "AWS_DEFAULT_REGION"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValueError, match="Bedrock requires a region"):
        BedrockProvider("test-model", api_key="test-token-placeholder")


@pytest.mark.anyio
async def test_bedrock_generation_options_populate_inference_config() -> None:
    """BedrockProvider merges constructor defaults and per-request GenerationOptions into inferenceConfig."""
    async with _endpoint([_final(), _final(), _final(), _final()]) as (bedrock, server):
        defaulted = _provider(
            server,
            temperature=0.6,
            max_tokens=256,
            top_p=0.9,
            stop_sequences=("END",),
        )
        runtime = AgentRuntime(agent=Agent(name="test"), model_provider=defaulted)
        await runtime.run_turn(TurnRequest(prompt="Default"))
        await runtime.run_turn(
            TurnRequest(
                prompt="Override",
                generation=GenerationOptions(
                    temperature=0.2,
                    max_tokens=64,
                    top_p=0.5,
                    top_k=20,
                    stop_sequences=("STOP", "DONE"),
                ),
            )
        )
        partial = AgentContext(metadata={GENERATION_OPTIONS_CONTEXT_KEY: GenerationOptions(temperature=0.4)})
        async for _ in defaulted.stream_chat((AgentMessage(role="user", content="Partial"),), (), "", context=partial):
            pass
        plain = _provider(server)
        async for _ in plain.stream_chat((AgentMessage(role="user", content="Plain"),), (), ""):
            pass

    assert bedrock.requests[0]["inferenceConfig"] == {
        "temperature": 0.6,
        "maxTokens": 256,
        "topP": 0.9,
        "stopSequences": ["END"],
    }
    assert bedrock.requests[1]["inferenceConfig"] == {
        "temperature": 0.2,
        "maxTokens": 64,
        "topP": 0.5,
        "stopSequences": ["STOP", "DONE"],
    }
    assert bedrock.requests[2]["inferenceConfig"] == {
        "temperature": 0.4,
        "maxTokens": 256,
        "topP": 0.9,
        "stopSequences": ["END"],
    }
    assert "inferenceConfig" not in bedrock.requests[3]
