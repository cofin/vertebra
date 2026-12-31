"""Tests for A2A 1.0 models, AgentCard JWS signing, and card discovery/memoization."""

from typing import Any

import pytest

from tests._support.http import sample_a2a_card
from vertebra.agent.a2a import (
    A2AConfig,
    A2AHttpHandler,
    A2AService,
    AgentCard,
    AgentCardSigner,
    AgentInterface,
    AgentSkill,
    Artifact,
    DataPart,
    FileContent,
    FilePart,
    Message,
    Task,
    TaskStatus,
    TextPart,
)
from vertebra.agent.a2a.models import A2ASendOptions, A2ATaskPage, AgentProvider
from vertebra.agent.a2a.sdk import A2ABindingsConfig
from vertebra.agent.a2a.service import serialize_struct
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import MCPConfig, MCPCore, ToolRegistry
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.typing import FrozenCamelizedStruct
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_a2a_1_0_models_camel_case_wire_roundtrip_and_card_validation() -> None:
    """Verify A2A 1.0 models serialize to camelCase and validate interface path bindings."""
    text_part = TextPart(text="Hello A2A")
    file_part = FilePart(file=FileContent(uri="file:///tmp/doc.txt", mime_type="text/plain"))
    data_part = DataPart(data={"temperature": 0.7})

    msg = Message(
        message_id="msg-101",
        role="user",
        parts=(text_part, file_part, data_part),
        context_id="ctx-42",
        metadata={"priority": "high"},
    )
    msg_bytes = encode_json_bytes(msg)
    msg_dict = decode_json(msg_bytes)

    assert msg_dict["messageId"] == "msg-101"
    assert msg_dict["contextId"] == "ctx-42"
    assert msg_dict["parts"][0]["kind"] == "text"
    assert msg_dict["parts"][1]["file"]["mimeType"] == "text/plain"
    assert msg_dict["parts"][2]["data"]["temperature"] == 0.7

    artifact = Artifact(
        artifact_id="art-202",
        parts=(text_part,),
        name="Summary",
        description="Summary artifact",
    )
    status = TaskStatus(state="working", message=msg)
    task = Task(task_id="task-303", status=status, artifacts=(artifact,), owner_id="tenant-a:user-1")
    task_dict = decode_json(encode_json_bytes(task))

    assert task_dict["taskId"] == "task-303"
    assert task_dict["status"]["state"] == "working"
    assert task_dict["artifacts"][0]["artifactId"] == "art-202"
    assert isinstance(msg, FrozenCamelizedStruct)
    assert isinstance(task, FrozenCamelizedStruct)
    assert isinstance(text_part, FrozenCamelizedStruct)
    assert "metadata" not in decode_json(encode_json_bytes(text_part))

    valid_card = sample_a2a_card("/a2a")
    valid_card.validate_for_path("/a2a")
    valid_card.validate_for_path("a2a")

    proxy_card = AgentCard(
        name="proxy-agent",
        supported_interfaces=(
            AgentInterface(
                url="https://gateway.example.com/agents/v1/a2a",
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            ),
        ),
    )
    proxy_card.validate_for_path("/a2a")

    invalid_binding_card = AgentCard(
        name="grpc-agent",
        supported_interfaces=(
            AgentInterface(
                url="http://localhost:8000/a2a",
                protocol_binding="GRPC",
                protocol_version="1.0",
            ),
        ),
    )
    with pytest.raises(ValueError, match="no supportedInterfaces with JSONRPC 1.0"):
        invalid_binding_card.validate_for_path("/a2a")

    mismatch_path_card = AgentCard(
        name="other-agent",
        supported_interfaces=(
            AgentInterface(
                url="http://localhost:8000/other-endpoint",
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            ),
        ),
    )
    with pytest.raises(ValueError, match="no supportedInterfaces with JSONRPC 1.0"):
        mismatch_path_card.validate_for_path("/a2a")


def test_agent_card_jws_signing_and_tamper_rejection() -> None:
    """Verify RFC 7515 JWS HS256 signing and constant-time tamper rejection."""
    card = sample_a2a_card()
    secret = "test-secret-signing-key-32-bytes!"

    signed_card = AgentCardSigner.sign(card, secret)
    assert len(signed_card.signatures) == 1
    sig = signed_card.signatures[0]
    assert sig.protected
    assert sig.signature

    assert AgentCardSigner.verify(signed_card, secret) is True
    assert AgentCardSigner.verify(signed_card, "wrong-secret-signing-key-32-bytes") is False

    tampered_skill = AgentSkill(
        id="summarize",
        name="Tampered Summarizer",
        description="Tampered description",
    )
    tampered_card = AgentCard(
        name=signed_card.name,
        description=signed_card.description,
        version=signed_card.version,
        supported_interfaces=signed_card.supported_interfaces,
        capabilities=signed_card.capabilities,
        skills=(tampered_skill,),
        signatures=signed_card.signatures,
    )
    assert AgentCardSigner.verify(tampered_card, secret) is False


@pytest.mark.parametrize("bad_secret", ["", "   ", "short-secret", b"x" * 31])
def test_agent_card_signer_rejects_short_or_blank_secrets(bad_secret: str | bytes) -> None:
    """Verify AgentCardSigner rejects empty, blank, or under-32-byte HMAC secrets."""
    card = sample_a2a_card()
    with pytest.raises(ValueError, match="secret"):
        AgentCardSigner.sign(card, bad_secret)
    signed = AgentCardSigner.sign(card, "valid-signing-secret-at-least-32-bytes")
    with pytest.raises(ValueError, match="secret"):
        AgentCardSigner.verify(signed, bad_secret)


def test_agent_card_signer_rejects_invalid_base64url_characters() -> None:
    """Verify AgentCardSigner.verify strictly validates base64url characters."""
    card = sample_a2a_card()
    secret = "valid-signing-secret-at-least-32-bytes"
    signed = AgentCardSigner.sign(card, secret)
    sig = signed.signatures[0]
    corrupted_sig = type(sig)(protected=f"{sig.protected}!!", signature=sig.signature)
    corrupted_card = AgentCard(
        name=signed.name,
        description=signed.description,
        version=signed.version,
        supported_interfaces=signed.supported_interfaces,
        capabilities=signed.capabilities,
        skills=signed.skills,
        signatures=(corrupted_sig,),
    )
    assert AgentCardSigner.verify(corrupted_card, secret) is False


def test_agent_card_signature_bytes_are_stable() -> None:
    """Verify a fixed card and secret produce the recorded JWS header, payload, and signature bytes."""
    card = sample_a2a_card()
    secret = "test-secret-signing-key-32-bytes!"

    assert AgentCardSigner.canonical_payload_bytes(card) == (
        b'{"capabilities":{},"description":"A2A test agent","name":"test-agent",'
        b'"skills":[{"description":"Summarizes text into bullet points",'
        b'"examples":["Summarize the latest quarterly report"],"id":"summarize","name":"Summarizer",'
        b'"tags":["nlp","text"]}],'
        b'"supportedInterfaces":[{"protocolBinding":"JSONRPC","protocolVersion":"1.0",'
        b'"url":"http://localhost:8000/a2a"}],"version":"1.0"}'
    )

    signature = AgentCardSigner.sign(card, secret).signatures[0]
    assert signature.protected == "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpPU0UifQ"
    assert signature.signature == "n6dP5586NUopnuHlXtSczrH82gb7syQ8kRDsN0FCVtI"
    assert AgentCard(name="default-version").to_dict()["version"] == "1.0"


async def test_a2a_http_handler_agent_card_etag_304_and_rust_discovery() -> None:
    """Verify GET /.well-known/agent-card.json returns ETag, supports 304, and populates discovery cache."""
    card = sample_a2a_card()
    service = A2AService(config=A2AConfig(agent_card=card))
    handler = A2AHttpHandler(service)

    status, headers, body = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert status == 200
    assert headers["A2A-Version"] == "1.0"
    assert headers["Content-Type"] == "application/json"
    assert "ETag" in headers
    etag = headers["ETag"]
    assert isinstance(body, bytes)
    assert decode_json(body)["name"] == "test-agent"

    status_304, _, body_304 = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {"if-none-match": etag},
        b"",
    )
    assert status_304 == 304
    assert body_304 == b""

    cleaned_etag = etag.strip('"')
    weak_etag = f"W/{cleaned_etag}"
    status_weak, _, _ = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {"if-none-match": weak_etag},
        b"",
    )
    assert status_weak == 304

    document = handler.discovery_document()
    assert document is not None
    assert document.path == "/.well-known/agent-card.json"
    assert document.body == card.to_json_bytes()
    assert document.etag == etag


async def test_a2a_agent_card_auto_interfaces_and_dynamic_request_url() -> None:
    """Verify AgentCard auto-populates JSONRPC 1.0 interface and resolves URL dynamically from request headers."""
    skill = AgentSkill(
        id="order-lookup",
        name="Order Lookup",
        description="Query order status.",
    )
    card = AgentCard(
        name="OrderSupportAgent",
        description="Resolves order status and shipment inquiries.",
        skills=(skill,),
    )
    assert card.supported_interfaces == ()
    assert card.has_explicit_interfaces() is False

    service = A2AService(A2AConfig(path="/a2a", agent_card=card))
    handler = A2AHttpHandler(service)

    status, headers, body = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {
            "Host": "agents.example.com",
            "X-Forwarded-Proto": "https",
        },
        b"",
    )
    assert status == 200
    assert "Vary" in headers
    assert isinstance(body, bytes)
    payload = decode_json(body)
    assert payload["name"] == "OrderSupportAgent"
    assert payload["supportedInterfaces"] == [
        {
            "url": "https://agents.example.com/a2a",
            "protocolBinding": "JSONRPC",
            "protocolVersion": "1.0",
        }
    ]

    status_fwd, _, body_fwd = await handler.handle_request(
        "GET",
        "/.well-known/agent-card.json",
        {"Forwarded": 'for=192.0.2.60;proto=https;host="mesh.internal.example:8443"'},
        b"",
    )
    assert status_fwd == 200
    assert isinstance(body_fwd, bytes)
    payload_fwd = decode_json(body_fwd)
    assert payload_fwd["supportedInterfaces"][0]["url"] == "https://mesh.internal.example:8443/a2a"

    assert handler.discovery_document() is None

    static_base_service = A2AService(
        A2AConfig(
            path="/a2a",
            base_url="https://static.agents.example.com",
            agent_card=card,
        )
    )
    static_base_handler = A2AHttpHandler(static_base_service)
    static_document = static_base_handler.discovery_document()
    assert static_document is not None
    assert decode_json(static_document.body)["supportedInterfaces"][0]["url"] == "https://static.agents.example.com/a2a"


async def test_a2a_skill_card_projects_from_toolspec_exposure() -> None:
    """A2AHttpHandler and AgentPlugin project AgentCard skills strictly from ToolSpec entries with 'a2a' in exposure."""
    registry = ToolRegistry()

    @tool(
        name="a2a_visible_tool",
        title="Visible A2A Skill",
        description="Projected into A2A agent card",
        exposure=frozenset({"mcp", "a2a"}),
    )
    def a2a_visible_tool(query: str) -> str:
        return query

    @tool(
        name="mcp_private_tool",
        description="Excluded from A2A agent card",
        exposure=frozenset({"mcp"}),
    )
    def mcp_private_tool(query: str) -> str:
        return query

    registry.register_tool(a2a_visible_tool)
    registry.register_tool(mcp_private_tool)

    card = sample_a2a_card()
    service = A2AService(config=A2AConfig(agent_card=card))
    handler = A2AHttpHandler(service, registry=registry)

    status, _, body = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert status == 200
    assert isinstance(body, bytes)
    card_doc = decode_json(body)
    skill_ids = [s["id"] for s in card_doc["skills"]]
    assert "a2a_visible_tool" in skill_ids
    assert "mcp_private_tool" not in skill_ids

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="dual-agent"),
            a2a=A2AConfig(agent_card=AgentCard(name="DualAgent", description="Dual protocol")),
        )
    )
    assert isinstance(plugin.mcp_service, MCPCore)
    assert type(plugin.mcp_service) is MCPCore
    assert isinstance(plugin.mcp_registry, ToolRegistry)
    assert type(plugin.mcp_registry) is ToolRegistry
    plugin.mcp_registry.register_tool(a2a_visible_tool)
    plugin.mcp_registry.register_tool(mcp_private_tool)
    assert plugin.a2a_service is not None
    resolved_plugin_card = plugin.a2a_service.resolve_agent_card()
    assert resolved_plugin_card is not None
    plugin_skill_ids = [s.id for s in resolved_plugin_card.skills]
    assert "a2a_visible_tool" in plugin_skill_ids
    assert "mcp_private_tool" not in plugin_skill_ids


class _CountingSigner:
    """Card signer that counts how often the card is built and signed."""

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, card: Any) -> Any:
        self.calls += 1
        return card


def _signed_card_handler(registry: ToolRegistry | None = None) -> tuple[A2AHttpHandler, _CountingSigner]:
    signer = _CountingSigner()
    service = A2AService(A2AConfig(agent_card=sample_a2a_card(), base_url="https://agent.test"), tool_registry=registry)
    return A2AHttpHandler(service, registry=registry, bindings=A2ABindingsConfig(card_signer=signer)), signer


async def test_card_is_built_once_per_origin() -> None:
    """Build and sign the public card once for repeated GETs from one origin."""
    handler, signer = _signed_card_handler()
    bodies = {(await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b""))[2] for _ in range(100)}
    assert len(bodies) == 1
    assert signer.calls == 1


async def test_matching_if_none_match_skips_the_build() -> None:
    """Answer a matching conditional GET with 304 from the memo."""
    handler, signer = _signed_card_handler()
    status, response_headers, _ = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert status == 200
    status, revalidated, body = await handler.handle_request(
        "GET", "/.well-known/agent-card.json", {"If-None-Match": f"W/{response_headers['ETag']}"}, b""
    )
    assert (status, body) == (304, b"")
    assert revalidated["ETag"] == response_headers["ETag"]
    assert signer.calls == 1


async def test_registry_change_refreshes_the_card() -> None:
    """Rebuild the card with a new body and ETag after an A2A tool is registered."""
    registry = ToolRegistry()
    handler, _ = _signed_card_handler(registry)
    _, first_headers, first = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")

    @tool(name="late_skill", description="Registered after the first GET", exposure=frozenset({"a2a"}))
    def late_skill(query: str) -> str:
        return query

    registry.register_tool(late_skill)
    _, second_headers, second = await handler.handle_request("GET", "/.well-known/agent-card.json", {}, b"")
    assert isinstance(first, bytes) and isinstance(second, bytes)
    assert second != first and second_headers["ETag"] != first_headers["ETag"]
    assert "late_skill" in [skill["id"] for skill in decode_json(second)["skills"]]


async def test_card_memo_is_bounded_by_origin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep at most 64 origins, dropping the least recently used one."""
    service = A2AService(A2AConfig(agent_card=sample_a2a_card()))
    handler = A2AHttpHandler(service)
    builds: list[object] = []
    resolve = service.resolve_agent_card

    def counting(*args: Any, **kwargs: Any) -> Any:
        builds.append(kwargs.get("headers"))
        return resolve(*args, **kwargs)

    monkeypatch.setattr(service, "resolve_agent_card", counting)
    for index in range(70):
        await handler.handle_request("GET", "/.well-known/agent-card.json", {"Host": f"h{index}.test"}, b"")
    assert len(builds) == 70
    await handler.handle_request("GET", "/.well-known/agent-card.json", {"Host": "h69.test"}, b"")
    assert len(builds) == 70
    await handler.handle_request("GET", "/.well-known/agent-card.json", {"Host": "h0.test"}, b"")
    assert len(builds) == 71


@pytest.mark.parametrize("bad_url", ["javascript:alert(1)", "ftp://example.com/a2a", "file:///etc/passwd", "http://"])
def test_a2a_card_and_provider_reject_non_http_urls(bad_url: str) -> None:
    """AgentInterface, AgentProvider, and AgentCard base_url reject non-http(s) URL schemes."""
    with pytest.raises(ValueError):
        AgentInterface(url=bad_url, protocol_binding="JSONRPC")
    with pytest.raises(ValueError):
        AgentProvider(organization="Org", url=bad_url)
    with pytest.raises(ValueError):
        AgentCard(name="agent").resolve_for_request(base_url=bad_url)


@pytest.mark.parametrize(
    ("card", "expected_keys", "expected_tenants"),
    [
        (
            AgentCard(name="minimal-agent"),
            {"name", "version", "capabilities"},
            [],
        ),
        (
            AgentCard(
                name="multi-tenant-agent",
                description="Handles multi-tenant requests",
                version="2.1",
                supported_interfaces=(
                    AgentInterface(url="https://example.com/a2a", protocol_binding="JSONRPC", tenant=None),
                    AgentInterface(url="https://example.com/acme/a2a", protocol_binding="JSONRPC", tenant="acme"),
                ),
            ),
            {"name", "description", "version", "capabilities", "supportedInterfaces"},
            [None, "acme"],
        ),
    ],
    ids=["minimal-defaults-omitted", "interfaces-tenant-cleanup"],
)
def test_agent_card_to_dict_matches_camel_case_wire_shape(
    card: AgentCard,
    expected_keys: set[str],
    expected_tenants: list[str | None],
) -> None:
    """AgentCard.to_dict produces camelCase wire shape with defaults omitted and null tenant stripped."""
    wire = card.to_dict()
    assert set(wire.keys()) == expected_keys
    assert wire["version"] == card.version
    assert decode_json(encode_json_bytes(wire)) == decode_json(card.to_json_bytes())
    interfaces = wire.get("supportedInterfaces", ())
    assert len(interfaces) == len(expected_tenants)
    for iface_dict, expected_tenant in zip(interfaces, expected_tenants, strict=True):
        if expected_tenant is None:
            assert "tenant" not in iface_dict
        else:
            assert iface_dict["tenant"] == expected_tenant


@pytest.mark.parametrize(
    "struct_cls",
    [A2ASendOptions, A2ATaskPage],
    ids=["A2ASendOptions", "A2ATaskPage"],
)
def test_cyclic_a2a_structs_enable_gc(struct_cls: type[A2ASendOptions] | type[A2ATaskPage]) -> None:
    """A2A structs containing arbitrary dicts or nested tasks enable cyclic GC tracking."""
    assert struct_cls.__struct_config__.gc is True


def test_serialize_struct_matches_json_wire_shape() -> None:
    """serialize_struct converts A2A structs to camelCase builtin dicts matching JSON wire shape."""
    msg = Message(
        message_id="msg-serialize-1",
        role="user",
        parts=(TextPart(text="hello"), DataPart(data={"count": 3})),
        context_id="ctx-1",
        metadata={"source": "unit"},
    )
    task = Task(
        task_id="task-serialize-1",
        status=TaskStatus(state="completed", message=msg),
        owner_id="tenant-a:alice",
    )
    serialized = serialize_struct(task)
    assert serialized["taskId"] == "task-serialize-1"
    assert serialized["ownerId"] == "tenant-a:alice"
    assert serialized["status"]["message"]["messageId"] == "msg-serialize-1"
    assert decode_json(encode_json_bytes(serialized)) == decode_json(encode_json_bytes(task))
