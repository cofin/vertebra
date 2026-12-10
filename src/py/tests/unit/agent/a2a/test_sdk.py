"""Verify Vertebra's official A2A protobuf adapter and interoperable card signatures."""

import asyncio
from collections.abc import Sequence
from contextlib import aclosing

import pytest
from a2a.server.context import ServerCallContext
from a2a.types import a2a_pb2 as proto
from a2a.utils import errors as a2a_errors
from a2a.utils.errors import (
    ContentTypeNotSupportedError,
    ExtensionSupportRequiredError,
    InvalidParamsError,
    PushNotificationNotSupportedError,
    UnsupportedOperationError,
    VersionNotSupportedError,
)
from a2a.utils.proto_utils import to_stream_response
from a2a.utils.signing import InvalidSignaturesError, create_signature_verifier
from google.protobuf.json_format import MessageToDict, ParseDict

from vertebra.agent.a2a import sdk as sdk_module
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.models import (
    A2ASendOptions,
    AgentCapabilities,
    AgentCard,
    Artifact,
    Message,
    Task,
    TaskArtifactUpdateEvent,
    TaskStatus,
    TaskStatusUpdateEvent,
    TextPart,
)
from vertebra.agent.a2a.sdk import (
    A2ABindingsConfig,
    A2ACall,
    A2ARequestHandler,
    build_agent_card,
    serialize_push_event,
)
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.a2a.signing import create_a2a_card_signer
from vertebra.agent.core.context import AgentContext, CallerIdentity, LoweredHeaders
from vertebra.utils.serializers import decode_json


@pytest.mark.anyio
async def test_sdk_checks_version_and_required_extension_before_work() -> None:
    """Reject unsupported wire requests and accept an official protobuf message."""
    options = A2ABindingsConfig(
        card_template=proto.AgentCard(
            capabilities=proto.AgentCapabilities(
                extensions=[proto.AgentExtension(uri="https://example.test/extension", required=True)],
            ),
        ),
    )
    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service, options)
        request = proto.SendMessageRequest(
            message=proto.Message(message_id="sdk-message", role=proto.ROLE_USER, parts=[proto.Part(text="hello")]),
        )
        with pytest.raises(VersionNotSupportedError):
            await handler.on_message_send(request, ServerCallContext(state={"headers": {"a2a-version": "1.1"}}))
        context = ServerCallContext(state={"headers": {"a2a-version": "1.0.8"}})
        with pytest.raises(ExtensionSupportRequiredError):
            await handler.on_message_send(request, context)
        context.requested_extensions.add("https://example.test/extension")
        result = await handler.on_message_send(request, context)

        assert isinstance(result, proto.Task)
        assert result.id and result.context_id and result.status.state == proto.TASK_STATE_COMPLETED
        assert result.status.message.role == proto.ROLE_AGENT


@pytest.mark.anyio
async def test_sdk_rejects_unknown_task_filter() -> None:
    """Reject undeclared values that are valid Protobuf enum representations."""
    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service)
        query = ParseDict({"status": 99}, proto.ListTasksRequest())
        with pytest.raises(InvalidParamsError, match="Unknown A2A task status"):
            await handler.on_list_tasks(query, ServerCallContext(state={"headers": {"a2a-version": "1.0"}}))


def test_signed_card_survives_official_protojson_roundtrip() -> None:
    """Sign the resolved card, then verify its actual wire shape with the peer SDK."""
    key = b"A card signing key with sufficient length"
    service = A2AService(config=A2AConfig(agent_card=AgentCard(name="Café 🛰️", description="Help with stock")))
    card = build_agent_card(
        service,
        A2ABindingsConfig(card_signer=create_a2a_card_signer(key, algorithm="HS256", key_id="fixture")),
        interfaces=[
            proto.AgentInterface(url="https://stock.test/a2a", protocol_binding="JSONRPC", protocol_version="1.0")
        ],
    )
    assert card is not None
    assert card.version == "1.0"
    assert list(card.default_input_modes) == ["text/plain", "application/json"]
    restored = ParseDict(MessageToDict(card), proto.AgentCard())
    verifier = create_signature_verifier(lambda kid, _: key if kid == "fixture" else b"", ["HS256"])
    verifier(restored)
    restored.supported_interfaces[0].url = "https://other.test/a2a"
    with pytest.raises(InvalidSignaturesError):
        verifier(restored)


@pytest.mark.anyio
async def test_advertised_capabilities_and_media_types_gate_execution() -> None:
    """Apply the same capability flags to discovery and all wire operations."""
    card = AgentCard(
        name="Text agent",
        capabilities=AgentCapabilities(streaming=False, push_notifications=False),
        default_input_modes=("text",),
    )
    async with aclosing(A2AService(A2AConfig(agent_card=card))) as service:
        handler = A2ARequestHandler(service)
        advertised = handler.card({})
        assert advertised is not None
        assert not advertised.capabilities.streaming and not advertised.capabilities.push_notifications
        context = ServerCallContext(state={"headers": {"a2a-version": "1.0"}})
        message = proto.Message(message_id="m", role=proto.ROLE_USER, parts=[proto.Part(text="hello")])
        request = proto.SendMessageRequest(message=message)
        async with aclosing(handler.on_message_send_stream(request, context)) as stream:
            with pytest.raises(UnsupportedOperationError):
                await anext(stream)
        with pytest.raises(PushNotificationNotSupportedError):
            await handler.on_get_task_push_notification_config(
                proto.GetTaskPushNotificationConfigRequest(task_id="task", id="webhook"), context
            )
        request.message.parts[0].media_type = "audio/ogg"
        with pytest.raises(ContentTypeNotSupportedError):
            await handler.on_message_send(request, context)
        request.message.parts[0].media_type = "text/plain; charset=utf-8"
        response = await handler.on_message_send(request, context)
        assert isinstance(response, proto.Task)
        assert response.status.state == proto.TASK_STATE_COMPLETED


@pytest.mark.anyio
async def test_direct_responder_outputs_message_as_an_official_wire_variant() -> None:
    """Support a pure message reply for both unary and streaming sends."""

    async def respond(message: Message, context: AgentContext) -> Message:
        return Message(message_id="answer", role="agent", parts=(TextPart(text="Hello"),))

    async with aclosing(A2AService(message_responder=respond)) as service:
        handler = A2ARequestHandler(service)
        context = ServerCallContext(state={"headers": {"a2a-version": "1.0"}})
        request = proto.SendMessageRequest(
            message=proto.Message(message_id="chat", role=proto.ROLE_USER, parts=[proto.Part(text="hello")])
        )
        reply = await handler.on_message_send(request, context)
        assert isinstance(reply, proto.Message) and reply.context_id
        assert reply.parts[0].text == "Hello"

        async with aclosing(handler.on_message_send_stream(request, context)) as stream:
            messages = [event async for event in stream]
        assert len(messages) == 1 and isinstance(messages[0], proto.Message)


class A2AServiceContext:
    """Own the executor lifecycle for each handler fixture."""

    async def __aenter__(self) -> A2AService:
        self.service = A2AService()
        return self.service

    async def __aexit__(self, *args: object) -> None:
        await self.service.aclose()


def _send_request(message_id: str) -> proto.SendMessageRequest:
    return proto.SendMessageRequest(
        message=proto.Message(message_id=message_id, role=proto.ROLE_USER, parts=[proto.Part(text="hello")])
    )


def _call() -> A2ACall:
    return A2ACall(headers={"a2a-version": "1.0"}, transport="JSONRPC")


def _wire_context() -> ServerCallContext:
    return ServerCallContext(state={"headers": {"a2a-version": "1.0"}})


@pytest.mark.anyio
async def test_model_send_and_proto_send_return_the_same_task() -> None:
    """Return equal results from the model operation and the protobuf method for equal input."""
    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service)
        model = await handler.send(
            _call(), Message(message_id="model", role="user", parts=(TextPart(text="hello"),)), A2ASendOptions()
        )
        wire = await handler.on_message_send(_send_request("wire"), _wire_context())
        assert isinstance(model, Task) and isinstance(wire, proto.Task)
        assert model.status.state == "completed"
        assert wire.status.state == proto.TASK_STATE_COMPLETED
        assert [part.text for part in wire.status.message.parts] == ["Processed: wire"]
        assert model.status.message is not None
        assert [part.text for part in model.status.message.parts if isinstance(part, TextPart)] == ["Processed: model"]


@pytest.mark.anyio
async def test_stream_span_covers_the_stream_and_parents_the_task_span() -> None:
    """End the RPC span at aclose and parent the executor's task span on it."""
    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service)
        stream = await handler.open_send_stream(
            _call(), Message(message_id="spanned", role="user", parts=(TextPart(text="hello"),)), A2ASendOptions()
        )
        events = [event async for event in stream]
        assert not [span for span in service.telemetry.span_exporter.get_spans() if span.name.startswith("a2a.rpc")]
        await stream.aclose()
        spans = service.telemetry.span_exporter.get_spans()
        rpc = [span for span in spans if span.name == "a2a.rpc.SendStreamingMessage"]
        task_spans = [span for span in spans if span.name.startswith("a2a.task")]
        assert len(rpc) == 1 and rpc[0].status_code == 200
        assert task_spans and all(span.parent_span_id == rpc[0].span_id for span in task_spans)
        assert isinstance(events[0], Task)
        assert isinstance(events[-1], TaskStatusUpdateEvent) and events[-1].status.state == "completed"


@pytest.mark.anyio
async def test_stream_can_be_consumed_from_a_different_task() -> None:
    """Read the first event in one task and the rest, plus aclose, in another without error."""
    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service)
        stream = handler.on_message_send_stream(_send_request("handoff"), _wire_context())
        first = await asyncio.create_task(anext(stream))

        async def finish() -> Sequence[object]:
            rest = [event async for event in stream]
            await stream.aclose()
            return rest

        rest = await asyncio.create_task(finish())
        assert isinstance(first, proto.Task)
        assert isinstance(rest[-1], proto.TaskStatusUpdateEvent)
        rpc = [
            span for span in service.telemetry.span_exporter.get_spans() if span.name == "a2a.rpc.SendStreamingMessage"
        ]
        assert len(rpc) == 1 and rpc[0].status_code == 200


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["send", "subscribe"])
async def test_open_stream_fails_before_any_event_when_streaming_is_disabled(operation: str) -> None:
    """Raise from open_* when streaming is disabled, before the service starts any work."""
    card = AgentCard(name="No streams", capabilities=AgentCapabilities(streaming=False))
    async with aclosing(A2AService(A2AConfig(agent_card=card))) as service:
        handler = A2ARequestHandler(service)
        with pytest.raises(UnsupportedOperationError):
            if operation == "send":
                await handler.open_send_stream(
                    _call(), Message(message_id="m", role="user", parts=(TextPart(text="x"),)), A2ASendOptions()
                )
            else:
                await handler.open_task_stream(_call(), "task")
        assert service.list_tasks().tasks == ()
        spans = service.telemetry.span_exporter.get_spans()
        assert [span.status_code for span in spans if span.name.startswith("a2a.rpc")] == [500]


@pytest.mark.anyio
async def test_no_producer_task_or_memory_stream_per_stream() -> None:
    """Keep only the consumer and the executor job alive while a stream is open."""
    release = asyncio.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await release.wait()
        return TaskStatus(state="completed"), ()

    service = A2AService(executor=execute)
    try:
        handler = A2ARequestHandler(service)
        before = asyncio.all_tasks()
        stream = handler.on_message_send_stream(_send_request("idle"), _wire_context())
        await anext(stream)
        await asyncio.sleep(0)
        started = asyncio.all_tasks() - before
        assert len(started) == 1
        release.set()
        assert isinstance([event async for event in stream][-1], proto.TaskStatusUpdateEvent)
        await stream.aclose()
    finally:
        await service.aclose()


@pytest.mark.parametrize(
    "event",
    [
        TaskStatusUpdateEvent(
            task_id="task-1",
            context_id="ctx-1",
            status=TaskStatus(state="working", timestamp="2026-11-28T12:00:00.123456+00:00"),
            metadata={"step": 1},
        ),
        TaskArtifactUpdateEvent(
            task_id="task-1",
            context_id="ctx-1",
            artifact=Artifact(artifact_id="a", parts=(TextPart(text="out"),)),
            append=True,
            last_chunk=True,
        ),
        TaskStatusUpdateEvent(
            task_id="task-1",
            status=TaskStatus(state="working", timestamp="2026-11-28T12:00:00.123456789+00:00"),
        ),
    ],
    ids=["status", "artifact", "nanosecond-timestamp"],
)
def test_push_event_bytes_equal_the_protobuf_form(event: TaskStatusUpdateEvent | TaskArtifactUpdateEvent) -> None:
    """Serialize push events to the same JSON value the protobuf path produces."""
    payload, media_type = serialize_push_event(event)
    assert media_type == "application/a2a+json"
    assert decode_json(payload) == MessageToDict(to_stream_response(sdk_module.event_to_wire(event)))


def test_a2a_version_header_validation_checks_all_values_and_truncates() -> None:
    """Duplicate or comma-separated invalid A2A-Version values fail with reflected value capped at 64 chars."""
    long_ver = "9" * 120
    with pytest.raises(a2a_errors.VersionNotSupportedError) as exc_info:
        A2ARequestHandler._validate_a2a_version_headers({"A2A-Version": f"1.0, {long_ver}"})
    assert "9" * 64 in str(exc_info.value)
    assert "9" * 65 not in str(exc_info.value)

    dup = LoweredHeaders.from_pairs([("A2A-Version", "1.0"), ("A2A-Version", "2.0")])
    with pytest.raises(a2a_errors.VersionNotSupportedError):
        A2ARequestHandler._validate_a2a_version_headers(dup)


@pytest.mark.anyio
async def test_a2a_extended_card_rejects_conflicting_path_and_param_tenant() -> None:
    """GetExtendedAgentCard rejects conflicting URL path tenant and params.tenant with InvalidParamsError."""
    card = AgentCard(name="tenant-agent")
    service = A2AService(config=A2AConfig(agent_card=card, extended_card=card))
    handler = A2ARequestHandler(service, options=A2ABindingsConfig())
    caller = AgentContext(CallerIdentity(user_id="alice", tenant_id="tenant-a"))
    call = A2ACall(headers={"A2A-Version": "1.0"}, transport="JSONRPC", context=caller, tenant="tenant-a")
    with pytest.raises(a2a_errors.InvalidParamsError, match="Conflicting tenant selectors"):
        await handler.extended_card(call, field_tenant="tenant-b")
