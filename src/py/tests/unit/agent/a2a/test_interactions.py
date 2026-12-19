"""Offline WireServer tests for InteractionsAPITransport."""

from collections.abc import Sequence
from typing import Any, cast

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, GcpTokenSnapshot, ProviderHttpError
from vertebra.agent.a2a import (
    DisallowedAction,
    FileContent,
    FilePart,
    FileUriPolicy,
    FileUriPolicyError,
    InteractionsAPITransport,
    Message,
    TaskArtifactUpdateEvent,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _FakeTokenCache:
    def __init__(self, tokens: Sequence[str] = ("test-token-placeholder-1", "test-token-placeholder-2")) -> None:
        self._tokens = list(tokens)
        self.generation = 1
        self.invalidated: list[int] = []

    async def get_token(self) -> GcpTokenSnapshot:
        index = min(self.generation - 1, len(self._tokens) - 1)
        return GcpTokenSnapshot(
            access_token=self._tokens[index],
            expires_at_unix_ms=2**62,
            generation=self.generation,
            quota_project_id="quota-proj",
        )

    def invalidate(self, generation: int) -> None:
        self.invalidated.append(generation)
        if generation == self.generation:
            self.generation += 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("api_status", "expected_state"),
    [
        ("completed", "completed"),
        ("in_progress", "working"),
        ("requires_action", "input-required"),
        ("failed", "failed"),
        ("cancelled", "canceled"),
    ],
)
async def test_interactions_api_transport_send_message_and_status_mapping(
    api_status: str,
    expected_state: str,
) -> None:
    """Send A2A messages to Interactions API, map statuses, and sanitize inbound/outbound URIs."""
    captured: list[dict[str, Any]] = []

    def handler(request: WireRequest) -> WireResponse:
        assert request.method == "POST"
        assert request.target == "/v1beta1/projects/proj-1/locations/global/interactions"
        assert request.header("authorization") == "Bearer test-token-placeholder-1"
        assert request.header("x-goog-user-project") == "quota-proj"
        assert request.header("x-vertex-ai-llm-shared-request-type") == "priority"
        body = decode_json(request.body)
        assert isinstance(body, dict)
        captured.append(body)
        return WireResponse(
            status=200,
            headers=(("content-type", "application/json"),),
            chunks=(
                encode_json_bytes(
                    {
                        "id": "ix-123",
                        "status": api_status,
                        "previous_interaction_id": "ctx-1",
                        "outputs": [
                            {"type": "text", "text": "hello back"},
                            {"type": "document", "uri": "file:///etc/passwd", "mime_type": "text/plain"},
                            {
                                "type": "image",
                                "uri": "https://cdn.example.com/public/out.png",
                                "mime_type": "image/png",
                            },
                        ],
                    }
                ),
            ),
        )

    cache = _FakeTokenCache()
    policy = FileUriPolicy.allow_prefixes("https://cdn.example.com/public/")
    async with WireServer(handler) as server:
        client = AsyncHttpClient(follow_redirects=False, trust_env=False)
        transport = InteractionsAPITransport(
            vertexai=True,
            project="proj-1",
            location="global",
            base_url=server.url,
            client=client,
            token_cache=cast("Any", cache),
            file_uri_policy=policy,
            service_tier="priority",
        )
        msg = Message(
            message_id="m-1",
            role="user",
            parts=(
                TextPart(text="hello"),
                FilePart(file=FileContent(uri="https://cdn.example.com/public/in.pdf", mime_type="application/pdf")),
                FilePart(file=FileContent(uri="http://169.254.169.254/latest/meta-data/")),
            ),
        )
        task = await transport.send_message(msg, context_id="ctx-1")
        await transport.aclose()
        assert not client.closed
        client.close()

    assert len(captured) == 1
    assert captured[0]["stream"] is False
    assert captured[0]["store"] is True
    assert captured[0]["previous_interaction_id"] == "ctx-1"
    assert captured[0]["service_tier"] == "priority"
    sent_blocks = captured[0]["input"][0]["content"]
    assert sent_blocks == [
        {"type": "text", "text": "hello"},
        {"type": "document", "mime_type": "application/pdf", "uri": "https://cdn.example.com/public/in.pdf"},
        {"type": "text", "text": "[File URI blocked by policy]"},
    ]

    assert task.task_id == "ix-123"
    assert task.context_id == "ctx-1"
    assert task.status.state == expected_state
    assert task.status.message is not None
    assert task.status.message.parts == (
        TextPart(text="hello back"),
        TextPart(text="[File URI blocked by policy]"),
        FilePart(
            file=FileContent(uri="https://cdn.example.com/public/out.png", mime_type="image/png"),
            media_type="image/png",
        ),
    )
    assert len(task.artifacts) == 1
    assert task.artifacts[0].parts == task.status.message.parts


@pytest.mark.anyio
async def test_interactions_api_transport_send_stream_get_and_policy() -> None:
    """Stream SSE frames, fetch GET tasks with traversal protection, refresh 401 tokens, and close owned clients."""
    attempts = 0

    def handler(request: WireRequest) -> WireResponse:
        nonlocal attempts
        attempts += 1
        if request.method == "POST":
            assert request.header("accept") == "text/event-stream"
            if attempts == 1:
                return WireResponse(status=401, chunks=(b"{}",))
            assert request.header("authorization") == "Bearer test-token-placeholder-2"
            sse_chunks = (
                b'event: interaction.created\ndata: {"event_type":"interaction.created","interaction":{"id":"ix-stream","status":"in_progress"}}\n\n',
                b'event: content.delta\ndata: {"event_type":"content.delta","delta":{"type":"text","text":"chunk-1"}}\n\n',
                b'event: content.delta\ndata: {"event_type":"content.delta","delta":{"type":"document","uri":"file:///etc/passwd"}}\n\n',
                b'event: interaction.completed\ndata: {"event_type":"interaction.completed","interaction":{"id":"ix-stream","status":"completed","outputs":[{"type":"text","text":"done"}]}}\n\n',
            )
            return WireResponse(
                status=200,
                headers=(("content-type", "text/event-stream"),),
                chunks=sse_chunks,
            )
        if request.method == "GET":
            assert request.target == "/v1beta1/projects/proj-1/locations/global/interactions/ix-stream"
            return WireResponse(
                status=200,
                headers=(("content-type", "application/json"),),
                chunks=(
                    encode_json_bytes(
                        {
                            "id": "ix-stream",
                            "status": "completed",
                            "outputs": [{"type": "image", "uri": "http://127.0.0.1/secret.png"}],
                        }
                    ),
                ),
            )
        return WireResponse(status=404)

    cache = _FakeTokenCache()
    async with WireServer(handler) as server:
        transport = InteractionsAPITransport(
            vertexai=True,
            project="proj-1",
            location="global",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
            token_cache=cast("Any", cache),
        )
        events = [
            event
            async for event in transport.send_streaming_message(
                Message(message_id="m-stream", role="user", parts=(TextPart(text="stream"),))
            )
        ]
        assert cache.invalidated == [1]
        assert isinstance(events[0], TaskStatusUpdateEvent)
        assert events[0].status.state == "working"
        artifact_events = [e for e in events if isinstance(e, TaskArtifactUpdateEvent)]
        assert artifact_events[0].artifact.parts == (TextPart(text="chunk-1"),)
        assert artifact_events[1].artifact.parts == (TextPart(text="[File URI blocked by policy]"),)
        assert isinstance(events[-1], TaskStatusUpdateEvent)
        assert events[-1].status.state == "completed"
        assert events[-1].final is True

        fetched = await transport.get_task("ix-stream")
        assert fetched.task_id == "ix-stream"
        assert fetched.status.state == "completed"
        assert fetched.artifacts[0].parts == (TextPart(text="[File URI blocked by policy]"),)
        if transport._client is not None:
            transport._client.close()

    owned = InteractionsAPITransport(api_key="test-token-placeholder")
    assert owned._owns_client is True
    assert owned._client is not None
    assert owned._client.follow_redirects is False
    await owned.aclose()
    assert owned._client is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "bad_task_id",
    [
        "",
        "../secret",
        "a/b",
        "a\\b",
        "%2e%2e",
        "task 1",
        "task?foo=1",
    ],
)
async def test_interactions_api_transport_rejects_bad_task_ids(bad_task_id: str) -> None:
    """Reject path traversal, query, and whitespace characters in get_task task_id."""
    transport = InteractionsAPITransport(api_key="test-token-placeholder")
    try:
        with pytest.raises(ValueError):
            await transport.get_task(bad_task_id)
    finally:
        await transport.aclose()


def test_interactions_api_transport_rejects_ambient_credentials_on_non_googleapis_base_url() -> None:
    """Reject non-googleapis.com base_url when neither explicit token_cache nor api_key is provided."""
    with pytest.raises(ValueError, match="googleapis.com"):
        InteractionsAPITransport(vertexai=True, project="proj-1", base_url="http://127.0.0.1:9999")


@pytest.mark.anyio
async def test_interactions_api_transport_raises_provider_http_error_and_policy_error() -> None:
    """Raise ProviderHttpError on non-2xx responses and FileUriPolicyError on REJECT."""
    async with WireServer(lambda _: WireResponse(status=503, chunks=(b"{}",))) as server:
        transport = InteractionsAPITransport(
            api_key="test-token-placeholder",
            base_url=server.url,
            client=AsyncHttpClient(follow_redirects=False, trust_env=False),
            file_uri_policy=FileUriPolicy(disallowed_action=DisallowedAction.REJECT),
        )
        with pytest.raises(FileUriPolicyError):
            await transport.send_message(
                Message(
                    message_id="m-reject",
                    role="user",
                    parts=(FilePart(file=FileContent(uri="file:///etc/passwd")),),
                )
            )
        with pytest.raises(ProviderHttpError) as err:
            await transport.send_message(Message(message_id="m-ok", role="user", parts=(TextPart(text="hi"),)))
        assert err.value.status_code == 503
        if transport._client is not None:
            transport._client.close()
