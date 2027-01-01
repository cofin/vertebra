"""Bedrock ConverseStream provider contract over REST event streams."""

import asyncio
import struct
import zlib
from base64 import b64encode
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import Any, cast

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, ProviderHttpError
from vertebra.agent import Agent, AgentRuntime, Tool, TurnRequest
from vertebra.agent.agents import AgentMessage, ProviderReplay
from vertebra.agent.core import TurnBudget
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import ToolCall, ToolResult
from vertebra.agent.providers.bedrock import AWSCredentials, BedrockProvider
from vertebra.agent.providers.types import BinaryPart, FileUriPart, ModelCapabilities, ServiceTier, TextPart
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions, RetryPolicy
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


async def test_bedrock_deadline_closes_late_stream() -> None:
    """A turn deadline drops the stalled connection at once."""
    async with _endpoint([_stream([], hold_open=True)]) as (_, server):
        runtime = AgentRuntime(agent=Agent(name="test"), model_provider=_provider(server))
        async with asyncio.timeout(1):
            result = await runtime.run_turn(TurnRequest(prompt="Hi", budget=TurnBudget(timeout_seconds=0.05)))
        assert result.status == "budget_exceeded"
        await server.wait_disconnect(1.0)
    assert [t for t in asyncio.all_tasks() if t is not asyncio.current_task() and not t.done()] == []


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


async def test_bedrock_bearer_api_key_skips_signature() -> None:
    """A Bedrock API key is sent as a bearer token without a signature."""
    async with _endpoint([_final()]) as (bedrock, server):
        provider = _provider(server, credentials={"api_key": "bedrock-key"})
        async for _ in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), ""):
            pass
    assert bedrock.wire[0].header("authorization") == "Bearer bedrock-key"
    assert bedrock.wire[0].header("x-amz-date") is None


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


@pytest.mark.parametrize("endpoint_url", [None, "https://bedrock.example.invalid"])
@pytest.mark.parametrize(
    ("aws_region", "default_region", "explicit_region", "expected_region"),
    [
        ("us-west-2", None, None, "us-west-2"),
        (None, "eu-central-1", None, "eu-central-1"),
        ("us-west-2", "eu-central-1", None, "us-west-2"),
        ("us-west-2", "eu-central-1", "ap-southeast-1", "ap-southeast-1"),
    ],
)
def test_bedrock_replay_key_matches_explicit_and_env_region(
    monkeypatch: pytest.MonkeyPatch,
    endpoint_url: str | None,
    aws_region: str | None,
    default_region: str | None,
    explicit_region: str | None,
    expected_region: str,
) -> None:
    """Environment-derived and explicit regions respect precedence and produce identical replay keys."""
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
    if aws_region is not None:
        monkeypatch.setenv("AWS_REGION", aws_region)
    if default_region is not None:
        monkeypatch.setenv("AWS_DEFAULT_REGION", default_region)
    resolved_provider = BedrockProvider(
        "test-model",
        region=explicit_region,
        endpoint_url=endpoint_url,
        api_key="test-token-placeholder",
        replay_scope="fixture",
    )
    explicit_provider = BedrockProvider(
        "test-model",
        region=expected_region,
        endpoint_url=endpoint_url,
        api_key="test-token-placeholder",
        replay_scope="fixture",
    )
    assert resolved_provider.region == expected_region
    assert f":{expected_region}:" in resolved_provider.replay_key
    assert resolved_provider.replay_key == explicit_provider.replay_key


@pytest.mark.parametrize("endpoint_url", [None, "https://bedrock.example.invalid"])
def test_bedrock_requires_region_eagerly(monkeypatch: pytest.MonkeyPatch, endpoint_url: str | None) -> None:
    """Constructing BedrockProvider without an explicit or environment region fails immediately."""
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
    with pytest.raises(ValueError, match="Bedrock requires a region"):
        BedrockProvider("test-model", endpoint_url=endpoint_url, api_key="test-token-placeholder")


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
                generation_options=GenerationOptions(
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


async def test_bedrock_generation_options_and_multimodal_parts() -> None:
    """Verify Bedrock capabilities, multimodal ContentParts, cachePoint, toolChoice, and aclose."""
    raw_image = b"\x89PNG\r\n"
    raw_pdf = b"%PDF-1.7"
    expected_image = b64encode(raw_image).decode("ascii")
    expected_pdf = b64encode(raw_pdf).decode("ascii")

    def lookup(sku: str) -> str:
        return sku

    message = AgentMessage(
        role="user",
        content=(
            TextPart(text="Inspect:", cache_control="ephemeral"),
            BinaryPart(data=raw_image, mime_type="image/png"),
            BinaryPart(data=raw_pdf, mime_type="application/pdf", filename="spec.pdf"),
            FileUriPart(uri="s3://bucket/photo.jpg", mime_type="image/jpeg"),
            FileUriPart(uri="s3://bucket/report.pdf", filename="report.pdf"),
        ),
    )

    async with _endpoint([_final()]) as (bedrock, server):
        injected_client = AsyncHttpClient(trust_env=False)
        provider = BedrockProvider(
            "test-model",
            region="us-east-1",
            endpoint_url=server.url,
            api_key="test-token-placeholder",
            max_tokens=512,
            client=injected_client,
        )
        assert provider.capabilities == ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=False,
            supports_thinking=True,
            supports_prompt_caching=True,
            supported_service_tiers=("standard",),
        )
        events = [
            event
            async for event in provider.stream_chat(
                (message,),
                (Tool(lookup),),
                "System",
                generation_options=GenerationOptions(
                    temperature=0.0,
                    max_tokens=128,
                    top_p=0.5,
                    stop_sequences=("END",),
                    tool_choice="lookup",
                ),
                service_tier="standard",
            )
        ]
        await provider.aclose()
        assert not injected_client.closed

        owned_provider = BedrockProvider(
            "test-model",
            region="us-east-1",
            endpoint_url=server.url,
            api_key="test-token-placeholder",
        )
        owned_provider._transport.open(server.url, headers={}, payload={}, dialect="bedrock_eventstream").close()
        owned_client = owned_provider._transport._client
        assert owned_client is not None
        await owned_provider.aclose()
        assert owned_client.closed
        assert owned_provider._transport._client is None

    assert "".join(event.text for event in events if event.event_type == "delta") == "Done"
    sent = bedrock.requests[0]
    assert sent["inferenceConfig"] == {
        "temperature": 0.0,
        "maxTokens": 128,
        "topP": 0.5,
        "stopSequences": ["END"],
    }
    assert sent["toolConfig"]["toolChoice"] == {"tool": {"name": "lookup"}}
    assert sent["messages"] == [
        {
            "role": "user",
            "content": [
                {"text": "Inspect:"},
                {"cachePoint": {"type": "default"}},
                {"image": {"format": "png", "source": {"bytes": expected_image}}},
                {"document": {"format": "pdf", "name": "spec.pdf", "source": {"bytes": expected_pdf}}},
                {"image": {"format": "jpeg", "source": {"s3Location": {"uri": "s3://bucket/photo.jpg"}}}},
                {
                    "document": {
                        "format": "pdf",
                        "name": "report.pdf",
                        "source": {"s3Location": {"uri": "s3://bucket/report.pdf"}},
                    }
                },
            ],
        }
    ]


@pytest.mark.parametrize(
    ("tool_choice", "expected_choice"),
    [
        ("auto", {"auto": {}}),
        ("required", {"any": {}}),
        ("lookup", {"tool": {"name": "lookup"}}),
        ("none", None),
    ],
)
async def test_bedrock_tool_choice_variants(tool_choice: str, expected_choice: dict[str, Any] | None) -> None:
    """Map tool_choice modes onto Bedrock toolConfig.toolChoice or omit toolConfig for none."""

    def lookup(sku: str) -> str:
        return sku

    async with _endpoint([_final()]) as (bedrock, server):
        provider = _provider(server)
        events = [
            event
            async for event in provider.stream_chat(
                (AgentMessage(role="user", content="Check"),),
                (Tool(lookup),),
                "",
                generation_options=GenerationOptions(tool_choice=tool_choice),
            )
        ]

    assert "".join(event.text for event in events if event.event_type == "delta") == "Done"
    if expected_choice is None:
        assert "toolConfig" not in bedrock.requests[0]
    else:
        assert bedrock.requests[0]["toolConfig"]["toolChoice"] == expected_choice


@pytest.mark.parametrize(
    ("bad_tier", "bad_uri"),
    [
        ("flex", None),
        ("priority", None),
        ("deferred", None),
        (None, "https://example.invalid/doc.pdf"),
        (None, "gs://bucket/doc.pdf"),
    ],
)
async def test_bedrock_rejects_unsupported_tier_and_non_s3_uri(
    bad_tier: ServiceTier | None,
    bad_uri: str | None,
) -> None:
    """Reject unsupported ServiceTier values and non-s3:// FileUriPart URIs with ValueError."""
    async with _endpoint([]) as (_, server):
        provider = _provider(server)
        messages = (
            (AgentMessage(role="user", content=(FileUriPart(uri=bad_uri, mime_type="application/pdf"),)),)
            if bad_uri is not None
            else (AgentMessage(role="user", content="Hello"),)
        )
        with pytest.raises(ValueError):
            _ = [event async for event in provider.stream_chat(messages, (), "", service_tier=bad_tier)]


async def test_bedrock_http_529_raises_provider_http_error() -> None:
    """Surface HTTP 529 from Bedrock streams as ProviderHttpError(529)."""
    async with _endpoint([WireResponse(status=529, chunks=(b"overloaded",))]) as (_, server):
        provider = _provider(server)
        with pytest.raises(ProviderHttpError) as error:
            _ = [event async for event in provider.stream_chat((AgentMessage(role="user", content="Hi"),), (), "")]
    assert error.value.status_code == 529


async def test_t07_bedrock_errors_cache_points_limits_and_tool_ids() -> None:
    """Encode Bedrock tool errors/text/json, system cache points, transport limits, and validate tool IDs."""
    from vertebra.utils.serializers import decode_json

    class _FakeSummary:
        usage = (1, 1, 0, 0, None)
        cost_usd = None
        complete = True
        finish_reason = "end_turn"
        response_model = "anthropic.claude"
        tool_calls: list[Any] = []
        replay = None
        continuation_token = None

    class _FakeBatch:
        deltas = [("delta", "ok")]
        first = True
        summary = _FakeSummary()

    class _FakeStream:
        async def next_batch(self) -> _FakeBatch:
            return _FakeBatch()

        def close(self) -> None:
            pass

    class _CapturingClient:
        def __init__(self) -> None:
            self.calls: list[dict[str, Any]] = []

        def provider_stream(self, url: str, **kwargs: Any) -> _FakeStream:
            self.calls.append({"url": url, **kwargs})
            return _FakeStream()

        def close(self) -> None:
            pass

    client = _CapturingClient()
    provider = BedrockProvider(
        "anthropic.claude-3-5-sonnet",
        region="us-east-1",
        api_key="bedrock-key",
        client=cast("AsyncHttpClient", client),
        cache_system=True,
        max_frame_bytes=4096,
        max_buffered_bytes=8192,
        timeout_s=6.0,
        max_hops=4,
    )
    with pytest.raises(ValueError, match="tool_call_id"):
        _ = [
            b
            async for b in provider.stream_chat_batches(
                (AgentMessage(role="tool", tool_call_id="   ", content="x"),), (), ""
            )
        ]
    assert client.calls == []

    messages = (
        AgentMessage(
            role="user",
            content=(TextPart(text="cached", cache_control="ephemeral"), TextPart(text="", cache_control="ephemeral")),
        ),
        AgentMessage(
            role="tool",
            tool_call_id="c1",
            tool_result=ToolResult(call_id="c1", name="t1", output="plain text"),
        ),
        AgentMessage(
            role="tool",
            tool_call_id="c2",
            tool_result=ToolResult(call_id="c2", name="t2", output={"k": 1}),
        ),
        AgentMessage(
            role="tool",
            tool_call_id="c3",
            tool_result=ToolResult(call_id="c3", name="t3", is_error=True, error="explicit err"),
        ),
        AgentMessage(
            role="tool",
            tool_call_id="c4",
            tool_result=ToolResult(call_id="c4", name="t4", is_error=True, error=None),
        ),
    )
    _ = [b async for b in provider.stream_chat_batches(messages, (), "System prompt")]
    body = decode_json(client.calls[0]["body"])
    assert body["system"] == [{"text": "System prompt"}, {"cachePoint": {"type": "default"}}]
    user_blocks = body["messages"][0]["content"]
    assert user_blocks[0] == {"text": "cached"}
    assert user_blocks[1] == {"cachePoint": {"type": "default"}}
    assert user_blocks[2] == {"toolResult": {"toolUseId": "c1", "content": [{"text": "plain text"}]}}
    assert user_blocks[3] == {"toolResult": {"toolUseId": "c2", "content": [{"json": {"k": 1}}]}}
    assert user_blocks[4] == {
        "toolResult": {"toolUseId": "c3", "status": "error", "content": [{"text": "explicit err"}]}
    }
    assert user_blocks[5] == {
        "toolResult": {"toolUseId": "c4", "status": "error", "content": [{"text": "Tool failed"}]}
    }
    assert client.calls[0]["max_frame_bytes"] == 4096

    _ = [b async for b in provider.stream_chat_batches((AgentMessage(role="user", content="hi"),), (), "")]
    empty_sys_body = decode_json(client.calls[1]["body"])
    assert "system" not in empty_sys_body
