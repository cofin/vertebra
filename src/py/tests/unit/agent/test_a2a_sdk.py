"""Verify Vertebra's official A2A protobuf adapter and interoperable card signatures."""

import pytest
from a2a.server.context import ServerCallContext
from a2a.types import a2a_pb2 as proto
from a2a.utils.errors import ExtensionSupportRequiredError, VersionNotSupportedError
from a2a.utils.signing import InvalidSignaturesError, create_signature_verifier
from google.protobuf.json_format import MessageToDict, ParseDict

from vertebra.agent.a2a.models import AgentCard
from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ARequestHandler, build_agent_card
from vertebra.agent.a2a.service import A2AConfig, A2AService
from vertebra.agent.a2a.signing import create_a2a_card_signer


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
    restored = ParseDict(MessageToDict(card), proto.AgentCard())
    verifier = create_signature_verifier(lambda kid, _: key if kid == "fixture" else b"", ["HS256"])
    verifier(restored)
    restored.supported_interfaces[0].url = "https://other.test/a2a"
    with pytest.raises(InvalidSignaturesError):
        verifier(restored)


class A2AServiceContext:
    """Own the executor lifecycle for each handler fixture."""

    async def __aenter__(self) -> A2AService:
        self.service = A2AService()
        return self.service

    async def __aexit__(self, *args: object) -> None:
        await self.service.aclose()
