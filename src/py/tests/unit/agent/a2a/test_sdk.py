"""Verify Vertebra's official A2A protobuf adapter and interoperable card signatures."""

import asyncio
import sys
from collections.abc import Sequence
from contextlib import aclosing
from typing import Literal

import a2a.plugins
import pytest
from a2a.server.context import ServerCallContext
from a2a.types import a2a_pb2 as proto
from a2a.utils import errors as a2a_errors
from a2a.utils.errors import (
    ContentTypeNotSupportedError,
    ExtensionSupportRequiredError,
    InvalidParamsError,
    PushNotificationNotSupportedError,
    TaskNotFoundError,
    UnsupportedOperationError,
    VersionNotSupportedError,
)
from a2a.utils.proto_utils import to_stream_response
from a2a.utils.signing import InvalidSignaturesError, create_signature_verifier
from google.protobuf.json_format import MessageToDict, ParseDict
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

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
    PROTOCOL_VERSION,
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


async def test_a2a_extended_card_rejects_conflicting_path_and_param_tenant() -> None:
    """GetExtendedAgentCard rejects conflicting URL path tenant and params.tenant with InvalidParamsError."""
    card = AgentCard(name="tenant-agent")
    service = A2AService(config=A2AConfig(agent_card=card, extended_card=card))
    handler = A2ARequestHandler(service, options=A2ABindingsConfig())
    caller = AgentContext(CallerIdentity(user_id="alice", tenant_id="tenant-a"))
    call = A2ACall(headers={"A2A-Version": "1.0"}, transport="JSONRPC", context=caller, tenant="tenant-a")
    with pytest.raises(a2a_errors.InvalidParamsError, match="Conflicting tenant selectors"):
        await handler.extended_card(call, field_tenant="tenant-b")


@pytest.mark.parametrize(
    ("expected_version", "header_value", "accepted"),
    [
        ("1.0", "1.0", True),
        ("1.0", "1.0.8", True),
        ("0.3", None, True),
        ("0.3", "", True),
        ("0.3", "0.3", True),
        ("0.3", "0.3.0", True),
        ("1.0", None, False),
        ("1.0", "", False),
        ("1.0", "0.3", False),
        ("0.3", "1.0", False),
        ("0.3", "2.0", False),
    ],
)
def test_validate_a2a_version_headers_dual_version(
    expected_version: Literal["1.0", "0.3"],
    header_value: str | None,
    accepted: bool,
) -> None:
    """Validate A2A-Version headers against both 1.0 and 0.3 expectations."""
    headers: dict[str, str] = {} if header_value is None else {"a2a-version": header_value}
    if accepted:
        A2ARequestHandler._validate_a2a_version_headers(headers, expected_version=expected_version)
    else:
        with pytest.raises(VersionNotSupportedError, match=expected_version):
            A2ARequestHandler._validate_a2a_version_headers(headers, expected_version=expected_version)


def test_validate_a2a_version_headers_v03_duplicate_truncation() -> None:
    """Truncate reflected duplicate header values to 64 chars for 0.3 validation too."""
    long_ver = "8" * 100
    dup = LoweredHeaders.from_pairs([("A2A-Version", "0.3"), ("A2A-Version", long_ver)])
    with pytest.raises(VersionNotSupportedError) as exc_info:
        A2ARequestHandler._validate_a2a_version_headers(dup, expected_version="0.3")
    assert "8" * 64 in str(exc_info.value)
    assert "8" * 65 not in str(exc_info.value)


@pytest.mark.parametrize(
    ("raw_protocol_version", "expected"),
    [
        ("0.3", "0.3"),
        ("1.0", "1.0"),
        (None, "1.0"),
        ("2.0", "1.0"),
    ],
)
def test_call_from_server_context_reads_protocol_version(
    raw_protocol_version: str | None,
    expected: Literal["1.0", "0.3"],
) -> None:
    """Extract protocol_version from ServerCallContext state defaulting to 1.0."""
    state: dict[str, object] = {"headers": {}}
    if raw_protocol_version is not None:
        state[PROTOCOL_VERSION] = raw_protocol_version
    call = A2ARequestHandler._call_from_server_context(ServerCallContext(state=state))
    assert call.protocol_version == expected


@pytest.mark.parametrize(
    ("protocol_version", "headers", "accepted"),
    [
        ("0.3", {}, True),
        ("0.3", {"a2a-version": "0.3.0"}, True),
        ("0.3", {"a2a-version": "1.0"}, False),
        ("1.0", {}, False),
    ],
)
async def test_handler_send_enforces_call_protocol_version(
    protocol_version: Literal["1.0", "0.3"],
    headers: dict[str, str],
    accepted: bool,
) -> None:
    """Authorize A2ACall using its declared protocol_version."""
    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service)
        call = A2ACall(headers=headers, transport="JSONRPC", protocol_version=protocol_version)
        msg = Message(message_id="dual-ver", role="user", parts=(TextPart(text="hello"),))
        if accepted:
            result = await handler.send(call, msg, A2ASendOptions())
            assert isinstance(result, Task) and result.status.state == "completed"
        else:
            with pytest.raises(VersionNotSupportedError):
                await handler.send(call, msg, A2ASendOptions())


def test_activated_extensions_returns_sorted_intersection() -> None:
    """Return sorted intersection of requested and advertised extension URIs."""
    options = A2ABindingsConfig(
        card_template=proto.AgentCard(
            capabilities=proto.AgentCapabilities(
                extensions=[
                    proto.AgentExtension(uri="https://example.test/ext-b"),
                    proto.AgentExtension(uri=""),
                    proto.AgentExtension(uri="https://example.test/ext-a"),
                ],
            ),
        ),
    )
    service = A2AService()
    try:
        handler = A2ARequestHandler(service, options)
        assert handler.advertised_extensions == frozenset({"https://example.test/ext-a", "https://example.test/ext-b"})
        assert handler.activated_extensions(
            frozenset(
                {
                    "https://example.test/ext-b",
                    "https://example.test/unadvertised",
                    "https://example.test/ext-a",
                }
            )
        ) == ("https://example.test/ext-a", "https://example.test/ext-b")
        assert handler.activated_extensions(frozenset({"https://example.test/unadvertised"})) == ()
        assert handler.activated_extensions(frozenset()) == ()
    finally:
        service.close()


def test_disabled_otel_plugin_does_not_import_otel_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave handler.plugins None and avoid importing a2a.plugins.otel when disabled."""
    monkeypatch.setitem(sys.modules, "a2a.plugins.otel", None)
    service = A2AService()
    try:
        handler = A2ARequestHandler(service)
        assert handler.plugins is None
    finally:
        service.close()


def test_enabled_otel_plugin_fails_loud_when_opentelemetry_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Raise ImportError immediately during handler init when OpenTelemetry is unavailable."""
    from a2a.plugins.otel import plugin as otel_plugin_mod

    monkeypatch.setattr(otel_plugin_mod, "_otel_installed", False)
    service = A2AService()
    try:
        with pytest.raises(ImportError, match="OpenTelemetryPlugin requires OpenTelemetry"):
            A2ARequestHandler(service, A2ABindingsConfig(enable_otel_plugin=True))
    finally:
        service.close()


async def test_otel_plugin_emits_unary_streaming_and_error_spans_without_global_mutation() -> None:
    """Emit instance-scoped OpenTelemetryPlugin spans for unary, stream, early close, and errors."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    release = asyncio.Event()

    async def execute(
        _message: Message, _context_id: str | None, _task_id: str
    ) -> tuple[TaskStatus, tuple[Artifact, ...]]:
        await release.wait()
        return TaskStatus(state="completed"), ()

    options = A2ABindingsConfig(enable_otel_plugin=True, otel_tracer_provider=provider)
    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service, options)
        assert handler.plugins is not None
        assert not a2a.plugins.get_global().has_server_hooks

        unary = await handler.send(
            _call(),
            Message(message_id="otel-unary", role="user", parts=(TextPart(text="hello"),)),
            A2ASendOptions(),
        )
        assert isinstance(unary, Task)
        spans = exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].name == "SendMessage"
        attrs = dict(spans[0].attributes or {})
        assert attrs["a2a.method.name"] == "SendMessage"
        assert attrs["a2a.protocol.version"] == "1.0"
        assert attrs["a2a.task.id"] == unary.task_id
        assert attrs["a2a.task.state"] == "TASK_STATE_COMPLETED"
        exporter.clear()

        v03_reply = await handler.send(
            A2ACall(headers={}, transport="JSONRPC", protocol_version="0.3"),
            Message(message_id="otel-v03", role="user", parts=(TextPart(text="hello"),)),
            A2ASendOptions(),
        )
        assert isinstance(v03_reply, Task)
        v03_spans = exporter.get_finished_spans()
        assert len(v03_spans) == 1
        assert dict(v03_spans[0].attributes or {})["a2a.protocol.version"] == "0.3"
        exporter.clear()

        stream = await handler.open_send_stream(
            _call(),
            Message(message_id="otel-stream", role="user", parts=(TextPart(text="hello"),)),
            A2ASendOptions(),
        )
        events = [event async for event in stream]
        assert events
        assert exporter.get_finished_spans() == ()
        await stream.aclose()
        await stream.aclose()
        stream_spans = exporter.get_finished_spans()
        assert len(stream_spans) == 1
        assert stream_spans[0].name == "SendStreamingMessage"
        assert stream_spans[0].status.status_code is not StatusCode.ERROR
        assert dict(stream_spans[0].attributes or {})["a2a.task.id"] == events[0].task_id
        exporter.clear()

        with pytest.raises(TaskNotFoundError):
            await handler.task(_call(), "missing-task-id")
        err_spans = exporter.get_finished_spans()
        assert len(err_spans) == 1
        assert err_spans[0].name == "GetTask"
        assert err_spans[0].status.status_code is StatusCode.ERROR
        assert dict(err_spans[0].attributes or {})["error.type"] == "TASK_NOT_FOUND"
        exporter.clear()

    gated_service = A2AService(executor=execute)
    try:
        gated_handler = A2ARequestHandler(gated_service, options)
        early_stream = await gated_handler.open_send_stream(
            _call(),
            Message(message_id="otel-early-close", role="user", parts=(TextPart(text="hello"),)),
            A2ASendOptions(),
        )
        first = await anext(early_stream)
        assert isinstance(first, Task)
        await early_stream.aclose()
        release.set()
        early_spans = exporter.get_finished_spans()
        assert len(early_spans) == 1
        assert early_spans[0].name == "SendStreamingMessage"
        assert early_spans[0].status.status_code is not StatusCode.ERROR
        assert dict(early_spans[0].attributes or {})["a2a.task.id"] == first.task_id
        assert not a2a.plugins.get_global().has_server_hooks
    finally:
        await gated_service.aclose()
        provider.shutdown()


async def test_run_with_plugins_reports_to_wire_failure_to_after_handler_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Call after_handler_run with error=exc and is_final=True when to_wire raises."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    options = A2ABindingsConfig(enable_otel_plugin=True, otel_tracer_provider=provider)
    recorded_responses: list[object] = []

    async with A2AServiceContext() as service:
        handler = A2ARequestHandler(service, options)
        plugins = handler.plugins
        assert plugins is not None
        original_after = plugins.after_handler_run

        async def recording_after(response: object) -> None:
            recorded_responses.append(response)
            await original_after(response)

        monkeypatch.setattr(plugins, "after_handler_run", recording_after)
        boom = RuntimeError("wire conversion failed")

        def failing_to_wire(_event: object) -> object:
            raise boom

        monkeypatch.setattr(sdk_module, "event_or_message_to_wire", failing_to_wire)
        with pytest.raises(RuntimeError, match="wire conversion failed"):
            await handler.send(
                _call(),
                Message(message_id="wire-fail", role="user", parts=(TextPart(text="hello"),)),
                A2ASendOptions(),
            )

        assert len(recorded_responses) == 1
        response = recorded_responses[0]
        assert getattr(response, "error", None) is boom
        assert getattr(response, "is_final", None) is True
        spans = exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].name == "SendMessage"
        assert spans[0].status.status_code is StatusCode.ERROR
    provider.shutdown()
