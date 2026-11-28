"""Verify Vertebra's official A2A protobuf adapter and interoperable card signatures."""

from contextlib import aclosing

import pytest
from a2a.server.context import ServerCallContext
from a2a.types import a2a_pb2 as proto
from a2a.utils.errors import (
    ContentTypeNotSupportedError,
    ExtensionSupportRequiredError,
    InvalidParamsError,
    PushNotificationNotSupportedError,
    UnsupportedOperationError,
    VersionNotSupportedError,
)
from a2a.utils.signing import InvalidSignaturesError, create_signature_verifier
from google.protobuf.json_format import MessageToDict, ParseDict

from vertebra.agent.a2a.models import AgentCapabilities, AgentCard, Message, TextPart
from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ARequestHandler, build_agent_card
from vertebra.agent.a2a.service import A2AConfig, A2AService
from vertebra.agent.a2a.signing import create_a2a_card_signer
from vertebra.agent.core.context import AgentContext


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
