"""Unit tests for Vertebra litestar-mcp integration."""

import asyncio
import hashlib
import json
import time
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, Literal, cast
from unittest.mock import MagicMock

import jwt
import litestar_mcp
import pytest
from cryptography.hazmat.primitives.asymmetric import ec
from jwt.algorithms import ECAlgorithm
from litestar import Litestar, get
from litestar.connection import ASGIConnection, Request
from litestar.exceptions import ImproperlyConfiguredException
from litestar.testing import TestClient
from litestar_mcp import MCPConfig as LitestarMCPConfig
from litestar_mcp import MCPSkillsConfig as LitestarMCPSkillsConfig
from litestar_queues import QueuePlugin, WorkerConfig

from tests.async_helpers import sleep_forever
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import IAP_ASSERTION_HEADER, IAP_ISSUER, IapIdentitySource
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.di import DIRegistry
from vertebra.extensions.litestar.agent import on_litestar_app_init
from vertebra.extensions.litestar.mcp import (
    JSONRPCFrameClassifier,
    ObjectStoreSkillSource,
    WellKnownAgentCardOffload,
    create_mcp_plugin,
    create_shm_mcp_task_config,
    route_paths,
)
from vertebra.extensions.litestar.queues import DITaskDependencyProvider, create_shm_queue_config
from vertebra.framework.security import RequestPathAudience
from vertebra.storage import AsyncObjectStore
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json


def test_agent_card_offload_etag_and_304_matching() -> None:
    """Verify WellKnownAgentCardOffload generates valid ETags and evaluates 304 matches."""
    card = {"name": "TestAgent", "version": "1.0.0", "description": "A test assistant"}
    offload = WellKnownAgentCardOffload.from_card(card)

    assert offload.etag.startswith('"')
    assert offload.etag.endswith('"')

    conn_match = MagicMock(spec=ASGIConnection)
    conn_match.headers = {"if-none-match": offload.etag}
    assert offload.matches_if_none_match(conn_match) is True
    resp_304 = offload.create_response(conn_match)
    assert resp_304.status_code == 304

    conn_mismatch = MagicMock(spec=ASGIConnection)
    conn_mismatch.headers = {"if-none-match": '"stale-etag"'}
    assert offload.matches_if_none_match(conn_mismatch) is False
    resp_200 = offload.create_response(conn_mismatch)
    assert resp_200.status_code == 200
    assert b"TestAgent" in resp_200.content


def test_jsonrpc_frame_accelerator() -> None:
    """Verify JSONRPCFrameClassifier classifies incoming JSON-RPC payloads."""
    accel = JSONRPCFrameClassifier()

    call_payload = b'{"jsonrpc": "2.0", "method": "tools/call", "params": {"name": "test"}, "id": 1}'
    kind, method, req_id = accel.classify(call_payload)
    assert kind == 1
    assert method == "tools/call"
    assert req_id == "1"

    notify_payload = b'{"jsonrpc": "2.0", "method": "notifications/progress", "params": {}}'
    notify_kind, notify_method, notify_id = accel.classify(notify_payload)
    assert notify_kind == 0
    assert notify_method == "notifications/progress"
    assert notify_id is None


@pytest.mark.parametrize(
    "payload",
    [b'{"jsonrpc":"2.0","method":1,"id":7}', b'{"jsonrpc":"2.0","method":null,"id":7}', b'{"method":["x"],"id":7}'],
    ids=["number", "null", "array"],
)
def test_jsonrpc_frame_accelerator_non_string_method_keeps_id(payload: bytes) -> None:
    """A non-string method classifies with method None so the caller can answer Invalid Request with the id."""
    assert JSONRPCFrameClassifier.classify(payload) == (1, None, "7")


@pytest.mark.parametrize(
    ("payload", "is_call", "is_notification", "is_batch"),
    [
        pytest.param(b'{"jsonrpc":"2.0","method":"tools/call","params":{"id":[1]},"id":1}', True, False, False),
        pytest.param(b'{"jsonrpc":"2.0","id":"a","method":"ping"}', True, False, False),
        pytest.param(b'{"jsonrpc":"2.0","method":"notifications/progress","params":{}}', False, True, False),
        pytest.param(b'{"jsonrpc":"2.0","id":1,"result":null}', False, False, False),
        pytest.param(b' [{"jsonrpc":"2.0","method":"ping","id":1}]', False, True, True),
    ],
    ids=["call-integer-id", "call-string-id", "notification", "response", "batch"],
)
def test_jsonrpc_frame_accelerator_predicates(
    payload: bytes, is_call: bool, is_notification: bool, is_batch: bool
) -> None:
    """Verify the accelerator predicates for valid JSON-RPC frames."""
    accel = JSONRPCFrameClassifier()
    assert accel.is_call(payload) is is_call
    assert accel.is_notification(payload) is is_notification
    assert accel.is_batch(payload) is is_batch


def test_jsonrpc_frame_accelerator_rejects_composite_id() -> None:
    """Verify a frame whose id is an array raises ValueError."""
    with pytest.raises(ValueError, match="JSON-RPC"):
        JSONRPCFrameClassifier.classify(b'{"jsonrpc":"2.0","method":"ping","id":[1]}')


async def test_object_store_skill_source_empty_list() -> None:
    """Verify ObjectStoreSkillSource lists skills from backing ObjectStore."""
    store_mock = MagicMock(spec_set=AsyncObjectStore)

    source = ObjectStoreSkillSource(store=store_mock, prefix="skills/")
    req_mock = MagicMock(spec=Request)
    skills = await source.list_skills(req_mock)
    assert skills == ()


def test_create_shm_mcp_task_config() -> None:
    """Verify create_shm_mcp_task_config configures Vertebra ResponseCacheStore."""
    task_cfg = create_shm_mcp_task_config()
    assert task_cfg.default_ttl_ms == 300_000
    assert task_cfg.max_ttl_ms == 3_600_000


def test_create_mcp_plugin() -> None:
    """Verify create_mcp_plugin initializes a LitestarMCP plugin."""
    plugin = create_mcp_plugin(name="Vertebra Agent MCP")
    assert type(plugin).__name__ == "LitestarMCP"


def test_missing_dependency_error_on_missing_mcp(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify MissingDependencyError with extra='mcp' when litestar_mcp is absent."""
    monkeypatch.setattr("vertebra.utils.module_loader.import_optional", lambda name: None)
    with pytest.raises(MissingDependencyError) as exc_info:
        ensure_module("litestar_mcp", package="litestar-mcp")
    assert exc_info.value.install_package == "litestar-mcp"

    with pytest.raises(MissingDependencyError) as plugin_exc:
        create_mcp_plugin(name="Vertebra Agent MCP")
    assert plugin_exc.value.package == "litestar-mcp"
    assert plugin_exc.value.install_package == "litestar-mcp"


def test_litestar_mcp_delegation_no_duplicate_opt_mcp_tool_and_canonical_well_known() -> None:
    """Litestar delegates /mcp to litestar-mcp without duplicate opt['mcp_tool'] entries and serves canonical /.well-known/mcp.json."""

    @get("/orders", opt={"mcp_tool": "list_orders"})
    async def list_orders() -> list[str]:
        """List active orders."""
        return ["ord-1", "ord-2"]

    mcp_plugin = create_mcp_plugin(name="litestar-orders-mcp", enable_tasks=False)
    agent_plugin = AgentPlugin(
        AgentPluginConfig(mcp=MCPConfig(server_name="litestar-orders-mcp", server_version="1.0.0"))
    )
    app = Litestar(route_handlers=[list_orders], plugins=[mcp_plugin, agent_plugin])

    with TestClient(app=app) as client:
        tools_resp = client.post(
            "/mcp",
            headers={
                "MCP-Protocol-Version": "2026-07-28",
                "Mcp-Method": "tools/list",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/list",
                "params": {
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                        "io.modelcontextprotocol/clientCapabilities": {},
                    }
                },
            },
        )
        assert tools_resp.status_code == 200
        tools_list = tools_resp.json()["result"]["tools"]
        tool_names = [t["name"] for t in tools_list]
        assert tool_names.count("list_orders") == 1

        wk_resp = client.get("/.well-known/mcp.json")
        assert wk_resp.status_code == 200
        wk_doc = wk_resp.json()
        assert wk_doc["protocolVersion"] == "2026-07-28"
        assert wk_doc["mcp_version"] == "2026-07-28"
        assert wk_doc["server"] == "litestar-orders-mcp"
        assert wk_doc["serverInfo"]["name"] == "litestar-orders-mcp"
        assert wk_doc["endpoint"] == "/mcp"
        assert "list_orders" in wk_doc["tools"]
        assert wk_doc["skills"] == []

    offload = WellKnownAgentCardOffload.from_mcp_config(
        MCPConfig(server_name="litestar-orders-mcp", server_version="1.0.0"),
        agent_plugin.mcp_registry,
    )
    offload_doc = decode_json(offload.body_bytes)
    assert set(offload_doc.keys()) == {
        "protocolVersion",
        "mcp_version",
        "server",
        "serverInfo",
        "endpoint",
        "tools",
        "skills",
    }
    assert offload_doc["protocolVersion"] == "2026-07-28"
    assert offload_doc["skills"] == []


def test_create_mcp_plugin_requires_litestar_mcp_0_22_0_and_protocol_versions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify create_mcp_plugin fails loud below 0.22.0 or without 2025-11-25 support."""
    monkeypatch.setattr(
        "vertebra.extensions.litestar.mcp.ensure_module",
        lambda *_args, **_kwargs: SimpleNamespace(SUPPORTED_PROTOCOL_VERSIONS=("2026-07-28", "2025-06-18")),
    )
    with pytest.raises(MissingDependencyError) as exc_info:
        create_mcp_plugin(name="Old MCP", enable_tasks=False)
    assert exc_info.value.package == "litestar-mcp"
    assert exc_info.value.install_package == "litestar-mcp>=0.22.0"

    monkeypatch.setattr(
        "vertebra.extensions.litestar.mcp.ensure_module",
        lambda *_args, **_kwargs: SimpleNamespace(SUPPORTED_PROTOCOL_VERSIONS=("2026-07-28", "2025-11-25")),
    )
    monkeypatch.setattr("vertebra.extensions.litestar.mcp.version", lambda _pkg: "0.21.0")
    with pytest.raises(MissingDependencyError) as version_exc:
        create_mcp_plugin(name="Old Version MCP", enable_tasks=False)
    assert version_exc.value.package == "litestar-mcp"
    assert version_exc.value.install_package == "litestar-mcp>=0.22.0"


def test_litestar_mcp_well_known_merges_skill_catalog_names(tmp_path: Path) -> None:
    """Verify _vertebra_mcp_well_known injects skill_catalog and includes its skill names."""
    skill_dir = tmp_path / "deploy-check"
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(
        "---\nname: deploy-check\ndescription: Check deploy readiness\ntitle: Deploy Check\n---\n# Deploy Check\n",
        encoding="utf-8",
    )

    assert "2025-11-25" in litestar_mcp.SUPPORTED_PROTOCOL_VERSIONS

    @get("/status", opt={"mcp_tool": "check_status"})
    async def check_status() -> dict[str, bool]:
        """Check status."""
        return {"ok": True}

    mcp_plugin = create_mcp_plugin(
        config=LitestarMCPConfig(
            name="litestar-skills-mcp",
            tasks=False,
            skills=LitestarMCPSkillsConfig(paths=[tmp_path]),
        )
    )
    app = Litestar(route_handlers=[check_status], plugins=[mcp_plugin])

    with TestClient(app=app) as client:
        wk_resp = client.get("/.well-known/mcp.json")
        assert wk_resp.status_code == 200
        wk_doc = wk_resp.json()
        assert "check_status" in wk_doc["tools"]
        assert wk_doc["skills"] == ["deploy-check"]

        init_resp = client.post(
            "/mcp",
            headers={"Accept": "application/json, text/event-stream"},
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "test"}},
            },
        )
        assert init_resp.status_code == 200
        assert init_resp.json()["result"]["protocolVersion"] == "2025-11-25"


@pytest.mark.parametrize("store_mode", ["sync", "async"])
async def test_object_store_skill_source_read_file_sync_and_async(store_mode: str) -> None:
    """Verify ObjectStoreSkillSource.read_file supports both sync and async stores via inspect.isawaitable."""
    payload = b"# Skill Guide\nUse tools safely.\n"
    expected_digest = f"sha256:{hashlib.sha256(payload).hexdigest()}"

    class _SyncStore:
        def __init__(self, data: dict[str, bytes]) -> None:
            self._data = data

        def get(self, key: str) -> bytes | None:
            return self._data.get(key)

    class _AsyncStore:
        def __init__(self, data: dict[str, bytes]) -> None:
            self._data = data

        async def get(self, key: str) -> bytes | None:
            return self._data.get(key)

    backing = {"skills/guide/SKILL.md": payload}
    store: Any = _SyncStore(backing) if store_mode == "sync" else _AsyncStore(backing)
    source = ObjectStoreSkillSource(store=store, prefix="skills")

    skill_file = litestar_mcp.SkillFile(
        relative_path="SKILL.md",
        path=None,
        uri="skill://guide/SKILL.md",
        mime_type="text/markdown",
        size=len(payload),
        digest=expected_digest,
    )
    missing_file = litestar_mcp.SkillFile(
        relative_path="missing.md",
        path=None,
        uri="skill://guide/missing.md",
        mime_type="text/markdown",
        size=0,
        digest=expected_digest,
    )
    skill = litestar_mcp.Skill(
        name="guide",
        description="Guide skill",
        uri="skill://guide/SKILL.md",
        frontmatter={"name": "guide", "description": "Guide skill"},
        files=(skill_file,),
    )
    req_mock = MagicMock(spec=Request)

    resolved = await source.read_file(req_mock, skill, skill_file)
    assert resolved == payload

    with pytest.raises(LookupError, match="missing.md"):
        await source.read_file(req_mock, skill, missing_file)


def test_configured_upstream_and_native_mcp_paths_preserve_catalog_and_dispatch() -> None:
    """Exercise configured route ownership, upstream tools filters and Litestar DI."""
    from litestar.di import NamedDependency, Provide
    from litestar.exceptions import NotAuthorizedException

    from vertebra.agent.core.schema import tool
    from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
    from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin

    def guard(connection: Any, route_handler: Any) -> None:
        if connection.headers.get("x-tool-access") != "granted":
            raise NotAuthorizedException

    @get(
        "/orders",
        tags=["public"],
        mcp_tool="upstream_orders",
        guards=[guard],
        dependencies={"prefix": Provide(lambda: "DI", sync_to_thread=False)},
        signature_namespace={"NamedDependency": NamedDependency},
    )
    async def orders(prefix: NamedDependency[str]) -> str:
        return f"{prefix} order"

    @get("/internal", tags=["internal"], mcp_tool="upstream_internal")
    async def internal() -> str:
        return "internal order"

    @tool(name="native_only")
    async def native_only() -> str:
        return "native tool"

    agent = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(path="/native", well_known_path="/native-card")))
    agent.mcp_registry.register_tool(native_only)
    vertebra = VertebraPlugin(
        VertebraConfig(
            mcp_config=LitestarMCPConfig(name="External", base_path="/external", include_tags=["public"], tasks=False),
            agent_config=agent,
        )
    )
    app = Litestar(route_handlers=[orders, internal], plugins=[vertebra])

    with TestClient(app=app) as client:

        def call(path: str, method: str, *, name: str | None = None, authorized: bool = False) -> Any:
            headers = {"MCP-Protocol-Version": "2026-07-28", "Mcp-Method": method, "Accept": MCP_HTTP_ACCEPT}
            params: dict[str, Any] = {"_meta": stateless_request_meta(capabilities={})}
            if name is not None:
                headers["Mcp-Name"] = name
                params["name"] = name
            if authorized:
                headers["X-Tool-Access"] = "granted"
            return client.post(
                path, headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
            )

        external = call("/external", "tools/list").json()["result"]["tools"]
        assert [entry["name"] for entry in external] == ["upstream_orders"]
        assert client.get("/.well-known/mcp.json").json()["tools"] == ["upstream_orders"]
        assert "DI order" in str(call("/external", "tools/call", name="upstream_orders", authorized=True).json())
        denial = call("/external", "tools/call", name="upstream_orders")
        assert "DI order" not in denial.text and (
            denial.status_code >= 400 or "error" in denial.json() or denial.json()["result"]["isError"]
        )
        native = call("/native", "tools/list").json()["result"]["tools"]
        assert [entry["name"] for entry in native] == ["native_only"]
        assert client.get("/native-card").json()["endpoint"] == "/native"


def test_same_path_discovery_uses_filtered_upstream_catalog() -> None:
    """Describe the endpoint owner when an explicit upstream plugin occupies the MCP path."""
    from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin

    @get("/allowed", mcp_tool="allowed")
    async def allowed() -> str:
        return "allowed"

    @get("/filtered", mcp_tool="filtered")
    async def filtered() -> str:
        return "filtered"

    upstream = VertebraPlugin(
        VertebraConfig(
            mcp_config=LitestarMCPConfig(
                name="Upstream", base_path="/shared", include_operations=["allowed"], tasks=False
            )
        )
    )
    agent = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(path="/shared")))
    with TestClient(app=Litestar(route_handlers=[allowed, filtered], plugins=[agent, upstream])) as client:
        descriptor = client.get("/.well-known/mcp.json").json()
        assert descriptor["server"] == "Upstream"
        assert descriptor["endpoint"] == "/shared"
        assert descriptor["tools"] == ["allowed"]


def test_litestar_mounts_configured_native_a2a_json_rpc_rest_and_streaming() -> None:
    """Exercise dual-version 0.3.0/1.0 A2A bindings, signing, streaming, and extensions on Litestar."""
    from a2a.client.card_resolver import parse_agent_card
    from a2a.types import a2a_pb2 as wire
    from a2a.utils.signing import create_signature_verifier

    from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, AgentCard
    from vertebra.agent.a2a.signing import create_a2a_card_signer

    class TokenIdentity:
        def resolve(self, request: Any) -> CallerIdentity | None:
            if request.headers.get("authorization") == "Bearer test-token-placeholder":
                return CallerIdentity(user_id="litestar-tester", auth_scheme="jwt")
            return None

    key = b"A Litestar fixture signing key with sufficient length"
    ext_a = "https://ext.example.test/a"
    ext_b = "https://ext.example.test/b"
    agent = AgentPlugin(
        AgentPluginConfig(
            identity_source=TokenIdentity(),
            mcp=None,
            a2a=A2AConfig(
                path="/agent-rpc",
                agent_card_path="/agent-discovery",
                base_url="https://native.example.test",
                agent_card=AgentCard(name="Native"),
                extended_card=AgentCard(name="Native Extended"),
            ),
            a2a_bindings=A2ABindingsConfig(
                http_json_path="/agent-rest",
                card_template=wire.AgentCard(
                    capabilities=wire.AgentCapabilities(
                        extensions=[wire.AgentExtension(uri=ext_a), wire.AgentExtension(uri=ext_b)]
                    )
                ),
                card_signer=create_a2a_card_signer(key, algorithm="HS256", key_id="test"),
            ),
        )
    )
    app = Litestar(plugins=[agent])
    with TestClient(app=app) as client:
        card = client.get("/agent-discovery", headers={"Forwarded": "host=spoofed.example.test;proto=https"})
        assert card.status_code == 200
        card_json = card.json()
        assert [(item["protocolBinding"], item["protocolVersion"]) for item in card_json["supportedInterfaces"]] == [
            ("JSONRPC", "1.0"),
            ("HTTP+JSON", "1.0"),
            ("JSONRPC", "0.3.0"),
            ("HTTP+JSON", "0.3.0"),
        ]
        assert card_json["protocolVersion"] == "0.3.0"
        assert card_json["url"] == "https://native.example.test/agent-rpc"
        assert card_json["preferredTransport"] == "JSONRPC"
        assert card_json["additionalInterfaces"]
        signed = parse_agent_card(dict(card_json))
        assert signed.supported_interfaces[0].url == "https://native.example.test/agent-rpc"
        create_signature_verifier(lambda *_: key, ["HS256"])(signed)
        assert client.get("/agent-discovery", headers={"If-None-Match": card.headers["ETag"]}).status_code == 304
        message = {"message": {"role": "ROLE_USER", "messageId": "mounted", "parts": [{"text": "hello"}]}}
        headers = {"A2A-Version": "1.0"}
        rpc = client.post(
            "/agent-rpc", json={"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": message}, headers=headers
        )
        assert rpc.status_code == 200
        task_id = rpc.json()["result"]["task"]["id"]
        assert client.get(f"/agent-rest/tasks/{task_id}", headers=headers).json()["id"] == task_id
        replay = client.post(
            "/agent-rpc", json={"jsonrpc": "2.0", "id": 2, "method": "SendMessage", "params": message}, headers=headers
        )
        assert replay.json()["result"]["task"]["id"] == task_id
        payload = {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "SendStreamingMessage",
            "params": {"message": {**message["message"], "messageId": "streaming"}},
        }
        stream = client.post("/agent-rpc/", json=payload, headers=headers)
        assert stream.status_code == 200 and stream.headers["Content-Type"].startswith("text/event-stream")
        frames = [
            decode_json(line.removeprefix("data: ")) for line in stream.text.splitlines() if line.startswith("data: ")
        ]
        assert frames[-1]["result"]["statusUpdate"]["status"]["state"] == "TASK_STATE_COMPLETED"

        v03_msg = {"message": {"role": "user", "messageId": "v03-rpc", "parts": [{"kind": "text", "text": "hi"}]}}
        v03_rpc = client.post(
            "/agent-rpc",
            json={"jsonrpc": "2.0", "id": 4, "method": "message/send", "params": v03_msg},
        )
        assert v03_rpc.status_code == 200
        assert v03_rpc.headers["A2A-Version"] == "0.3"
        v03_ext_absent = client.post(
            "/agent-rpc",
            json={"jsonrpc": "2.0", "id": 5, "method": "agent/getAuthenticatedExtendedCard"},
            headers={"Authorization": "Bearer test-token-placeholder"},
        )
        assert v03_ext_absent.status_code == 200
        assert v03_ext_absent.headers["A2A-Version"] == "0.3"
        assert v03_ext_absent.json()["result"]["name"] == "Native Extended"
        v03_ext_explicit = client.post(
            "/agent-rpc",
            json={"jsonrpc": "2.0", "id": 6, "method": "agent/getAuthenticatedExtendedCard"},
            headers={"A2A-Version": "0.3", "Authorization": "Bearer test-token-placeholder"},
        )
        assert v03_ext_explicit.status_code == 200
        assert v03_ext_explicit.headers["A2A-Version"] == "0.3"
        assert v03_ext_explicit.json()["result"]["name"] == "Native Extended"

        v03_headers = {"A2A-Version": "0.3"}
        v03_rest_msg = {"request": {"role": "ROLE_USER", "messageId": "v03-rest", "content": [{"text": "hello"}]}}
        v03_sent = client.post("/agent-rest/v1/message:send", json=v03_rest_msg, headers=v03_headers)
        assert v03_sent.status_code == 200
        assert v03_sent.headers["A2A-Version"] == "0.3"
        v03_task_id = v03_sent.json()["task"]["id"]
        v03_get = client.get(f"/agent-rest/v1/tasks/{v03_task_id}", headers=v03_headers)
        assert v03_get.status_code == 200
        assert v03_get.headers["A2A-Version"] == "0.3"
        assert v03_get.json()["id"] == v03_task_id
        v03_stream = client.post(
            "/agent-rest/v1/message:stream",
            json={"request": {**v03_rest_msg["request"], "messageId": "v03-stream"}},
            headers=v03_headers,
        )
        assert v03_stream.status_code == 200
        assert v03_stream.headers["A2A-Version"] == "0.3"
        assert v03_stream.headers["Content-Type"].startswith("text/event-stream")
        v03_frames = [
            decode_json(line.removeprefix("data: "))
            for line in v03_stream.text.splitlines()
            if line.startswith("data: ")
        ]
        assert v03_frames
        assert v03_frames[-1]["statusUpdate"]["status"]["state"] == "TASK_STATE_COMPLETED"
        v03_card = client.get(
            "/agent-rest/v1/card",
            headers={**v03_headers, "Authorization": "Bearer test-token-placeholder"},
        )
        assert v03_card.status_code == 200
        assert v03_card.headers["A2A-Version"] == "0.3"
        assert v03_card.json()["name"] == "Native Extended"
        assert v03_card.json()["protocolVersion"] == "0.3.0"

        ext_resp = client.post(
            "/agent-rpc",
            json={"jsonrpc": "2.0", "id": 7, "method": "SendMessage", "params": message},
            headers=[("A2A-Version", "1.0"), ("X-A2A-Extensions", ext_b), ("X-A2A-Extensions", ext_a)],
        )
        assert ext_resp.status_code == 200
        assert ext_resp.headers["A2A-Extensions"] == f"{ext_a}, {ext_b}"
        assert ext_resp.headers["X-A2A-Extensions"] == f"{ext_a}, {ext_b}"

        raw_body = json.dumps({"jsonrpc": "2.0", "id": 8, "method": "SendMessage", "params": message}).encode()

        async def call_raw(raw_headers: list[tuple[bytes, bytes]]) -> tuple[int, dict[str, str], bytes]:
            sent: list[dict[str, Any]] = []
            delivered = False

            async def receive() -> dict[str, Any]:
                nonlocal delivered
                if delivered:
                    return {"type": "http.disconnect"}
                delivered = True
                return {"type": "http.request", "body": raw_body, "more_body": False}

            async def send(event: dict[str, Any]) -> None:
                sent.append(event)

            scope: dict[str, Any] = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "https",
                "path": "/agent-rpc",
                "raw_path": b"/agent-rpc",
                "query_string": b"",
                "headers": [(b"content-type", b"application/json"), *raw_headers],
                "server": ("native.example.test", 443),
            }
            await cast("Any", app)(scope, receive, send)
            start = next(event for event in sent if event["type"] == "http.response.start")
            body = b"".join(event.get("body", b"") for event in sent if event["type"] == "http.response.body")
            resp_headers = {k.decode("latin1").lower(): v.decode("latin1") for k, v in start["headers"]}
            return int(start["status"]), resp_headers, body

        dup_ext_status, dup_ext_headers, _ = asyncio.run(
            call_raw(
                [
                    (b"a2a-version", b"1.0"),
                    (b"x-a2a-extensions", ext_b.encode()),
                    (b"x-a2a-extensions", ext_a.encode()),
                ]
            )
        )
        assert dup_ext_status == 200
        assert dup_ext_headers["a2a-extensions"] == f"{ext_a}, {ext_b}"
        assert dup_ext_headers["x-a2a-extensions"] == f"{ext_a}, {ext_b}"

        dup_ver_status, _, dup_ver_body = asyncio.run(call_raw([(b"a2a-version", b"0.3"), (b"a2a-version", b"1.0")]))
        assert dup_ver_status == 200
        dup_ver_error = decode_json(dup_ver_body)["error"]
        assert dup_ver_error["code"] == -32009
        assert dup_ver_error["data"][0]["reason"] == "VERSION_NOT_SUPPORTED"

        canceled = client.post(f"/agent-rest/tasks/{task_id}:cancel", headers=headers)
        assert canceled.status_code == 400
        assert canceled.json()["error"]["details"][0]["reason"] == "TASK_NOT_CANCELABLE"
        assert client.post("/a2a", json=payload, headers=headers).status_code == 404

        async def wait_for_cancel(*args: Any) -> Any:
            await sleep_forever()

        assert agent.a2a_service is not None
        agent.a2a_service.executor = wait_for_cancel
        queued = {
            "message": {**message["message"], "messageId": "cancelable"},
            "configuration": {"returnImmediately": True},
        }
        started = client.post("/agent-rest/message:send", json=queued, headers=headers)
        active_id = started.json()["task"]["id"]
        stopped = client.post(f"/agent-rest/tasks/{active_id}:cancel", headers=headers)
        assert stopped.status_code == 200
        assert stopped.json()["status"]["state"] == "TASK_STATE_CANCELED"


@pytest.mark.parametrize(
    ("conflict_path", "http_method"),
    [
        ("/rest/v1/message:send", "POST"),
        ("/rest/v1/tasks/{id:str}", "GET"),
        ("/rest/v1/card", "GET"),
    ],
    ids=["v1-message-send", "v1-tasks-renamed-param", "v1-card"],
)
def test_litestar_a2a_rejects_v03_rest_route_collisions(
    conflict_path: str, http_method: Literal["GET", "POST"]
) -> None:
    """Placeholder-normalized collision checks reject user routes overlapping A2A 0.3 /v1 paths."""
    from litestar import route

    from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, AgentCard

    if "{id:str}" in conflict_path:

        @route(conflict_path, http_method=http_method)
        async def conflict(id: str) -> dict[str, str]:
            return {"id": id}
    else:

        @route(conflict_path, http_method=http_method)
        async def conflict() -> dict[str, str]:
            return {"ok": "true"}

    agent = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(
                path="/rpc",
                agent_card_path="/card",
                base_url="https://native.example.test",
                agent_card=AgentCard(name="Native"),
            ),
            a2a_bindings=A2ABindingsConfig(http_json_path="/rest"),
        )
    )
    with pytest.raises(ValueError, match="A2A route collision:"):
        Litestar(route_handlers=[conflict], plugins=[agent])


def test_explicit_litestar_a2a_mount_accepts_sdk_handler_and_keeps_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    """Use the actual upstream constructor and Litestar SSE without SDK HTTP dispatch."""
    import sys

    from a2a.types import a2a_pb2 as wire
    from litestar.exceptions import NotAuthorizedException
    from litestar_mcp.a2a.config import A2AConfig as LitestarA2AConfig

    from vertebra.agent.a2a import A2AConfig, A2ARequestHandler, A2AService
    from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin
    from vertebra.extensions.litestar.mcp import LitestarA2AMount

    monkeypatch.setitem(sys.modules, "sse_starlette", None)

    def guard(connection: Any, route_handler: Any) -> None:
        if connection.headers.get("x-a2a-access") != "granted":
            raise NotAuthorizedException

    service = A2AService(A2AConfig(enable_push_notifications=False))
    mount = LitestarA2AMount(
        agent_card=wire.AgentCard(
            name="SDK owner",
            version="1.0",
            capabilities=wire.AgentCapabilities(streaming=True),
            supported_interfaces=[
                wire.AgentInterface(
                    url="https://agents.example.test/sdk-a2a", protocol_version="1.0", protocol_binding="JSONRPC"
                )
            ],
        ),
        request_handler=A2ARequestHandler(service),
        config=LitestarA2AConfig(path="/sdk-a2a", agent_card_path="/sdk-card", guards=[guard]),
    )
    with TestClient(app=Litestar(plugins=[VertebraPlugin(VertebraConfig(a2a_config=mount))])) as client:
        card = client.get("/sdk-card")
        assert card.status_code == 200 and card.json()["name"] == "SDK owner"
        params = {"message": {"role": "ROLE_USER", "messageId": "upstream-stream", "parts": [{"text": "hello"}]}}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "SendStreamingMessage", "params": params}
        assert client.post("/sdk-a2a", json=payload, headers={"A2A-Version": "1.0"}).status_code == 401
        streamed = client.post("/sdk-a2a", json=payload, headers={"A2A-Version": "1.0", "X-A2A-Access": "granted"})
        assert streamed.status_code == 200 and streamed.headers["Content-Type"].startswith("text/event-stream")
        assert "TASK_STATE_COMPLETED" in streamed.text


async def test_object_store_skills_bound_aggregate_and_publish_live_catalog() -> None:
    """Serve bounded indexed data and reflect replacements/removals through actual MCP."""
    from dataclasses import replace

    from litestar.testing import AsyncTestClient

    from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta

    class RangeStore:
        def __init__(self) -> None:
            self.blobs: dict[str, bytes] = {"skills/guide/SKILL.md": b"guide"}

        async def head(self, key: str) -> SimpleNamespace:
            return SimpleNamespace(size=len(self.blobs[key]))

        async def get_range(self, key: str, offset: int, length: int) -> bytes:
            return self.blobs[key][offset : offset + length]

    def manifest(
        name: str,
        content: bytes,
        *,
        tags: tuple[str, ...] = ("public",),
        additional: tuple[litestar_mcp.SkillFile, ...] = (),
    ) -> litestar_mcp.Skill:
        main = replace(litestar_mcp.SkillFile.from_content(name, "SKILL.md", content), content=None)
        return litestar_mcp.Skill(
            name=name,
            description="Object storage guide",
            uri=f"skill://{name}/SKILL.md",
            frontmatter={"name": name, "description": "Object storage guide"},
            files=(main, *additional),
            tags=tags,
        )

    store = RangeStore()
    source = ObjectStoreSkillSource(store, max_files_per_skill=2, max_bytes_per_skill=10)
    source.register_skill(manifest("guide", b"guide"))
    source.register_skill(manifest("hidden", b"hidden", tags=("internal",)))
    extra = litestar_mcp.SkillFile.from_content("excess", "example.md", b"123456")
    with pytest.raises(litestar_mcp.SkillIntegrityError, match="aggregate byte limit"):
        source.register_skill(manifest("excess", b"123456", additional=(extra,)))
    one = litestar_mcp.SkillFile.from_content("excess", "1.md", b"a")
    two = litestar_mcp.SkillFile.from_content("excess", "2.md", b"b")
    with pytest.raises(litestar_mcp.SkillIntegrityError, match="file count limit"):
        source.register_skill(manifest("excess", b"a", additional=(one, two)))

    plugin = create_mcp_plugin(
        LitestarMCPConfig(tasks=False, skills=LitestarMCPSkillsConfig(sources=[source]), include_tags=["public"])
    )

    async with AsyncTestClient(app=Litestar(plugins=[plugin])) as client:

        async def invoke(method: str, *, uri: str | None = None) -> dict[str, Any]:
            headers = {"MCP-Protocol-Version": "2026-07-28", "Mcp-Method": method, "Accept": MCP_HTTP_ACCEPT}
            params: dict[str, Any] = {"_meta": stateless_request_meta(capabilities={})}
            if uri is not None:
                params["uri"] = uri
                headers["Mcp-Name"] = uri
            response = await client.post(
                "/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
            )
            return cast("dict[str, Any]", response.json())

        assert (await client.get("/.well-known/mcp.json")).json()["skills"] == ["guide"]
        uri = "skill://guide/SKILL.md"
        assert (await invoke("resources/read", uri=uri))["result"]["contents"][0]["text"] == "guide"
        store.blobs["skills/guide/SKILL.md"] = b"longer bytes"
        assert "error" in await invoke("resources/read", uri=uri)
        await source.update_skill(manifest("replacement", b"replacement"[:9]))
        assert await source.remove_skill("guide")
        assert (await client.get("/.well-known/mcp.json")).json()["skills"] == ["replacement"]
        skills = (await invoke("skills/list"))["result"]["skills"]
        assert [skill["frontmatter"]["name"] for skill in skills] == ["replacement"]
        assert "error" in await invoke("resources/read", uri=uri)


def test_agent_protocol_mount_refuses_nested_litestar_route_claim() -> None:
    """Resolve router prefixes before claiming framework HTTP endpoints."""
    from litestar import Router, post

    @post("/tooling")
    async def existing_http_post() -> dict[str, bool]:
        return {"existing": True}

    router = Router(path="/internal", route_handlers=[existing_http_post])
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(path="/internal/tooling")))
    with pytest.raises(ValueError, match="/internal/tooling"):
        Litestar(route_handlers=[router], plugins=[plugin])


def test_mcp_tasks_in_process_executor_with_queue_dependency_provider() -> None:
    """Verify explicit in_process task executor avoids QueueTaskExecutor clash with task_dependency_provider."""
    in_process_task_cfg = create_shm_mcp_task_config(executor="in_process")
    assert in_process_task_cfg.executor is None

    provider = DITaskDependencyProvider(DIRegistry("mcp-tasks", ()))
    worker_cfg = WorkerConfig(placement="external")

    @get("/ping", mcp_tool="ping")
    async def ping() -> dict[str, str]:
        """Return health status."""
        return {"status": "ok"}

    queue_plugin_ok = QueuePlugin(create_shm_queue_config(task_dependency_provider=provider, worker=worker_cfg))
    mcp_plugin_ok = create_mcp_plugin(name="In-Process MCP", enable_tasks=True, task_executor="in_process")
    app_ok = Litestar(route_handlers=[ping], plugins=[queue_plugin_ok, mcp_plugin_ok])
    with TestClient(app=app_ok) as client:
        wk_resp = client.get("/.well-known/mcp.json")
        assert wk_resp.status_code == 200
        assert "ping" in wk_resp.json()["tools"]

    queue_plugin_cfg = QueuePlugin(create_shm_queue_config(task_dependency_provider=provider, worker=worker_cfg))
    mcp_plugin_cfg = create_mcp_plugin(
        config=LitestarMCPConfig(name="In-Process Config MCP", tasks=in_process_task_cfg)
    )
    app_cfg = Litestar(route_handlers=[ping], plugins=[queue_plugin_cfg, mcp_plugin_cfg])
    with TestClient(app=app_cfg) as client:
        assert client.get("/.well-known/mcp.json").status_code == 200

    queue_plugin_default = QueuePlugin(create_shm_queue_config(task_dependency_provider=provider, worker=worker_cfg))
    mcp_plugin_default = create_mcp_plugin(name="Default Executor MCP", enable_tasks=True)
    with pytest.raises(ImproperlyConfiguredException, match="task_dependency_provider"):
        Litestar(route_handlers=[ping], plugins=[queue_plugin_default, mcp_plugin_default])


def test_create_mcp_plugin_rejects_config_and_task_executor_together() -> None:
    """Verify create_mcp_plugin raises ValueError when both config and task_executor are supplied."""
    with pytest.raises(ValueError, match="task_executor"):
        create_mcp_plugin(
            config=LitestarMCPConfig(name="Explicit Config MCP", tasks=False),
            task_executor="in_process",
        )


@pytest.mark.parametrize("empty_raw_path", [False, True])
def test_litestar_mcp_and_a2a_forward_raw_path_for_iap_audience(empty_raw_path: bool) -> None:
    """Litestar-mounted MCP and A2A endpoints forward raw_path (falling back on empty bytes) to IAP."""
    from vertebra.agent.a2a import A2AConfig, AgentCard

    key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    public_jwk["kid"] = "iap-litestar-1"
    now = int(time.time())

    def _token(aud: str) -> str:
        return jwt.encode(
            {
                "iss": IAP_ISSUER,
                "aud": aud,
                "sub": "accounts.google.com:77",
                "email": "litestar@example.com",
                "iat": now - 10,
                "exp": now + 300,
            },
            key,
            algorithm="ES256",
            headers={"kid": "iap-litestar-1"},
        )

    iap_source = IapIdentitySource(
        audience=RequestPathAudience("https://svc.example.com"),
        jwks={"keys": [public_jwk]},
    )
    plugin = AgentPlugin(
        AgentPluginConfig(
            identity_source=iap_source,
            mcp=MCPConfig(path="/mcp", trust_proxy_identity=True, identity_source=iap_source),
            a2a=A2AConfig(path="/rpc", agent_card_path="/card", agent_card=AgentCard(name="IapLitestar")),
        )
    )

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.auth_scheme}"

    assert plugin.mcp_service is not None
    plugin.mcp_service.registry.register_tool(whoami)

    app = Litestar(plugins=[plugin])
    target_app: Any = app
    if empty_raw_path:

        async def _blank_raw_path(scope: dict[str, Any], receive: Any, send: Any) -> None:
            patched = {**scope, "raw_path": b""} if scope.get("type") == "http" else scope
            await app(cast("Any", patched), receive, send)

        target_app = _blank_raw_path

    mcp_call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}}
    with TestClient(app=target_app) as client:
        ok_mcp = client.post(
            "/mcp",
            json=mcp_call,
            headers={
                "mcp-protocol-version": "2025-11-25",
                IAP_ASSERTION_HEADER: _token("https://svc.example.com/mcp"),
            },
        )
        assert ok_mcp.status_code == 200
        assert ok_mcp.json()["result"]["content"][0]["text"] == "accounts.google.com:77|iap"

        bad_mcp = client.post(
            "/mcp",
            json=mcp_call,
            headers={
                "mcp-protocol-version": "2025-11-25",
                IAP_ASSERTION_HEADER: _token("https://svc.example.com/other"),
            },
        )
        assert bad_mcp.status_code == 200
        assert bad_mcp.json()["result"]["content"][0]["text"] == "None|anonymous"

        a2a_headers = {"A2A-Version": "1.0", IAP_ASSERTION_HEADER: _token("https://svc.example.com/rpc")}
        bad_a2a_headers = {"A2A-Version": "1.0", IAP_ASSERTION_HEADER: _token("https://svc.example.com/other")}
        send_payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "SendMessage",
            "params": {"message": {"role": "ROLE_USER", "messageId": "m-iap", "parts": [{"text": "hello"}]}},
        }
        created = client.post("/rpc", json=send_payload, headers=a2a_headers)
        assert created.status_code == 200
        task_id = created.json()["result"]["task"]["id"]

        get_payload = {"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": task_id}}
        ok_get = client.post("/rpc", json=get_payload, headers=a2a_headers)
        assert ok_get.status_code == 200
        assert ok_get.json()["result"]["id"] == task_id

        bad_get = client.post("/rpc", json=get_payload, headers=bad_a2a_headers)
        assert bad_get.status_code == 200
        assert "error" in bad_get.json()


def test_route_paths_supports_litestar_v3_controller_and_router_without_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """route_paths instantiates owner-free Controllers and walks Router.route_handlers when .routes is absent."""
    from vertebra.extensions.litestar.mcp import route_paths

    class _FakeHandler:
        def __init__(self, paths: tuple[str, ...]) -> None:
            self.paths = paths

    class _FakeRouter:
        def __init__(self, path: str, route_handlers: list[Any]) -> None:
            self.path = path
            self.route_handlers = route_handlers

    class _FakeController:
        path = "/ctrl"
        route_handlers = [_FakeHandler(("/items",))]

        def __init__(self) -> None:
            pass

        def as_router(self) -> _FakeRouter:
            return _FakeRouter(self.path, list(self.route_handlers))

    fake_litestar = SimpleNamespace(Router=_FakeRouter, Controller=_FakeController)
    monkeypatch.setattr("vertebra.extensions.litestar.mcp.ensure_module", lambda *_args, **_kwargs: fake_litestar)

    nested = _FakeRouter("/api", [_FakeRouter("/v1", [_FakeHandler(("/health",))]), _FakeController])
    assert route_paths([nested]) == {"/api/v1/health", "/api/ctrl/items"}


@pytest.mark.parametrize(
    ("router_path", "handler_paths", "expected"),
    [
        ("/api", {"/api/mcp"}, {"/api/mcp"}),
        ("/api", {"/api"}, {"/api"}),
        ("/api", {"/api2/mcp"}, {"/api/api2/mcp"}),
        ("/", {"/mcp"}, {"/mcp"}),
        ("", {"/mcp"}, {"/mcp"}),
    ],
    ids=["already-prefixed-child", "exact-prefix", "similar-prefix", "root-slash-prefix", "empty-prefix"],
)
def test_route_paths_avoids_double_prefixing_v3_handlers(
    monkeypatch: pytest.MonkeyPatch,
    router_path: str,
    handler_paths: set[str],
    expected: set[str],
) -> None:
    """Litestar 3 Routers without .routes do not double-prefix already-prefixed handler paths."""

    class _FakeHandler:
        def __init__(self, paths: set[str]) -> None:
            self.paths = paths

    class _FakeRouter:
        routes = None

        def __init__(self, path: str, route_handlers: list[Any]) -> None:
            self.path = path
            self.route_handlers = route_handlers

    class _FakeController:
        pass

    fake_litestar = SimpleNamespace(Router=_FakeRouter, Controller=_FakeController)
    monkeypatch.setattr("vertebra.extensions.litestar.mcp.ensure_module", lambda *_args, **_kwargs: fake_litestar)

    router = _FakeRouter(router_path, [_FakeHandler(handler_paths)])
    assert route_paths([router]) == expected


@pytest.mark.parametrize("mapping_kind", ["dict", "mapping_proxy"])
def test_on_litestar_app_init_preserves_existing_mcp_registry_dependency(mapping_kind: str) -> None:
    """on_litestar_app_init accepts any Mapping on dependencies and preserves pre-registered mcp_registry."""
    existing_provider = object()
    raw_deps = {"mcp_registry": existing_provider}
    app_config = SimpleNamespace(
        state={},
        dependencies=raw_deps if mapping_kind == "dict" else MappingProxyType(raw_deps),
        on_startup=[],
        on_shutdown=[],
    )
    plugin = AgentPlugin(AgentPluginConfig(mcp=None))

    on_litestar_app_init(plugin, app_config)

    assert isinstance(app_config.dependencies, dict)
    assert app_config.dependencies["mcp_registry"] is existing_provider
    assert "agent_runtime" in app_config.dependencies
