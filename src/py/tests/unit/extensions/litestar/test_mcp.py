"""Unit tests for Vertebra litestar-mcp integration."""

from __future__ import annotations

import hashlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import litestar_mcp
import pytest
from litestar import Litestar, get
from litestar.exceptions import ImproperlyConfiguredException
from litestar.testing import TestClient
from litestar_mcp import MCPConfig as LitestarMCPConfig
from litestar_mcp import MCPSkillsConfig as LitestarMCPSkillsConfig
from litestar_queues import QueuePlugin, WorkerConfig

from vertebra.agent.mcp import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.extensions.litestar.mcp import (
    JSONRPCFrameAccelerator,
    ObjectStoreSkillSource,
    WellKnownAgentCardOffload,
    create_mcp_plugin,
    create_shm_mcp_task_config,
)
from vertebra.extensions.litestar.queues import DITaskDependencyProvider, create_shm_queue_config
from vertebra.framework.di import DIRegistry
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json


def test_agent_card_offload_etag_and_304_matching() -> None:
    """Verify WellKnownAgentCardOffload generates valid ETags and evaluates 304 matches."""
    card = {"name": "TestAgent", "version": "1.0.0", "description": "A test assistant"}
    offload = WellKnownAgentCardOffload.from_card(card)

    assert offload.etag.startswith('"')
    assert offload.etag.endswith('"')

    conn_match = MagicMock()
    conn_match.headers = {"if-none-match": offload.etag}
    assert offload.matches_if_none_match(conn_match) is True
    resp_304 = offload.create_response(conn_match)
    assert resp_304.status_code == 304

    conn_mismatch = MagicMock()
    conn_mismatch.headers = {"if-none-match": '"stale-etag"'}
    assert offload.matches_if_none_match(conn_mismatch) is False
    resp_200 = offload.create_response(conn_mismatch)
    assert resp_200.status_code == 200
    assert b"TestAgent" in resp_200.content


def test_jsonrpc_frame_accelerator() -> None:
    """Verify JSONRPCFrameAccelerator classifies incoming JSON-RPC payloads."""
    accel = JSONRPCFrameAccelerator()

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
    assert JSONRPCFrameAccelerator.classify(payload) == (1, None, "7")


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
    accel = JSONRPCFrameAccelerator()
    assert accel.is_call(payload) is is_call
    assert accel.is_notification(payload) is is_notification
    assert accel.is_batch(payload) is is_batch


def test_jsonrpc_frame_accelerator_rejects_composite_id() -> None:
    """Verify a frame whose id is an array raises ValueError."""
    with pytest.raises(ValueError, match="JSON-RPC"):
        JSONRPCFrameAccelerator.classify(b'{"jsonrpc":"2.0","method":"ping","id":[1]}')


@pytest.mark.anyio
async def test_object_store_skill_source_empty_list() -> None:
    """Verify ObjectStoreSkillSource lists skills from backing ObjectStore."""
    store_mock = MagicMock()
    store_mock.list_objects = AsyncMock(return_value=[])

    source = ObjectStoreSkillSource(store=store_mock, prefix="skills/")
    req_mock = MagicMock()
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
        "vertebra.extensions.litestar.mcp.plugin.ensure_module",
        lambda *_args, **_kwargs: SimpleNamespace(SUPPORTED_PROTOCOL_VERSIONS=("2026-07-28", "2025-06-18")),
    )
    with pytest.raises(MissingDependencyError) as exc_info:
        create_mcp_plugin(name="Old MCP", enable_tasks=False)
    assert exc_info.value.package == "litestar-mcp"
    assert exc_info.value.install_package == "litestar-mcp>=0.22.0"

    monkeypatch.setattr(
        "vertebra.extensions.litestar.mcp.plugin.ensure_module",
        lambda *_args, **_kwargs: SimpleNamespace(SUPPORTED_PROTOCOL_VERSIONS=("2026-07-28", "2025-11-25")),
    )
    monkeypatch.setattr("vertebra.extensions.litestar.mcp.plugin.version", lambda _pkg: "0.21.0")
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


@pytest.mark.anyio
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
    req_mock = MagicMock()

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
            raise NotAuthorizedException()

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
    """Exercise the shared Vertebra A2A binding on the Litestar HTTP stack."""
    import anyio
    from a2a.types import a2a_pb2 as wire
    from a2a.utils.signing import create_signature_verifier
    from google.protobuf.json_format import ParseDict

    from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, AgentCard
    from vertebra.agent.a2a.signing import create_a2a_card_signer

    key = b"A Litestar fixture signing key with sufficient length"
    agent = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(
                path="/agent-rpc",
                agent_card_path="/agent-discovery",
                base_url="https://native.example.test",
                agent_card=AgentCard(name="Native"),
            ),
            a2a_bindings=A2ABindingsConfig(
                http_json_path="/agent-rest", card_signer=create_a2a_card_signer(key, algorithm="HS256", key_id="test")
            ),
        )
    )
    with TestClient(app=Litestar(plugins=[agent])) as client:
        card = client.get("/agent-discovery", headers={"Forwarded": "host=spoofed.example.test;proto=https"})
        assert card.status_code == 200
        assert [item["protocolBinding"] for item in card.json()["supportedInterfaces"]] == ["JSONRPC", "HTTP+JSON"]
        signed = ParseDict(card.json(), wire.AgentCard())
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
        canceled = client.post(f"/agent-rest/tasks/{task_id}:cancel", headers=headers)
        assert canceled.status_code == 400
        assert canceled.json()["error"]["details"][0]["reason"] == "TASK_NOT_CANCELABLE"
        assert client.post("/a2a", json=payload, headers=headers).status_code == 404

        async def wait_for_cancel(*args: Any) -> Any:
            await anyio.sleep_forever()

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
            raise NotAuthorizedException()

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


@pytest.mark.anyio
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

    provider = DITaskDependencyProvider(DIRegistry())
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
