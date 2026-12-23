"""Unit tests for A2A X-A2A-Tenant fallback precedence and agent_card_route_opt."""

from collections.abc import Mapping

import pytest
from a2a.types import a2a_pb2 as proto
from google.protobuf.json_format import ParseDict

from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, A2AHttpHandler, A2AService, AgentCard
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.framework import Vertebra
from vertebra.utils.serializers import decode_json, encode_json_bytes

_BASE_HEADERS = {"host": "agent.test", "a2a-version": "1.0"}
_USER_MESSAGE = {"message": {"role": "ROLE_USER", "messageId": "m-1", "parts": [{"text": "hello"}]}}


def _rpc(method: str, params: Mapping[str, object]) -> bytes:
    return encode_json_bytes({"jsonrpc": "2.0", "id": "req-1", "method": method, "params": dict(params)})


def test_a2a_config_validates_tenant_header_token() -> None:
    """A2AConfig defaults tenant_header to X-A2A-Tenant, allows None, and accepts valid tokens."""
    default_cfg = A2AConfig()
    assert default_cfg.tenant_header == "X-A2A-Tenant"
    assert default_cfg.agent_card_route_opt == {}

    disabled_cfg = A2AConfig(tenant_header=None)
    assert disabled_cfg.tenant_header is None

    custom_cfg = A2AConfig(tenant_header="X-Custom_Tenant.1")
    assert custom_cfg.tenant_header == "X-Custom_Tenant.1"


@pytest.mark.parametrize(
    "invalid",
    ["", "   ", "X-A2A-Tenant ", " X-A2A-Tenant", "X A2A", "X-Tenant:1", "X-Tenant\r\nBad", "X-Ü"],
)
def test_a2a_config_rejects_invalid_tenant_header_token(invalid: str) -> None:
    """A2AConfig rejects invalid tenant_header tokens with ValueError."""
    with pytest.raises(ValueError, match="tenant_header"):
        A2AConfig(tenant_header=invalid)


async def test_a2a_tenant_header_fallback_precedence_and_fail_closed_auth() -> None:
    """Enforce path > payload > header precedence and fail-closed authorize_tenant across JSON-RPC and HTTP+JSON."""
    allowed_pairs = {("alice", "red"), ("alice", "green")}

    async def authorize_tenant(ctx: AgentContext, tenant: str) -> bool:
        return (ctx.identity.user_id, tenant) in allowed_pairs

    service = A2AService(A2AConfig(path="/rpc", agent_card=AgentCard(name="TenantAgent")))
    try:
        handler = A2AHttpHandler(
            service,
            bindings=A2ABindingsConfig(http_json_path="/rest", authorize_tenant=authorize_tenant),
        )
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))

        status, _, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**_BASE_HEADERS, "X-A2A-Tenant": "  green  "},
            _rpc("SendMessage", _USER_MESSAGE),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        rpc_resp = decode_json(payload)
        assert "result" in rpc_resp
        green_task = ParseDict(rpc_resp["result"], proto.SendMessageResponse()).task

        status, _, payload = await handler.handle_request(
            "GET",
            f"/rest/tasks/{green_task.id}",
            {**_BASE_HEADERS, "x-a2a-tenant": "green"},
            b"",
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        assert ParseDict(decode_json(payload), proto.Task()).id == green_task.id

        status, _, payload = await handler.handle_request(
            "GET",
            f"/rest/tasks/{green_task.id}",
            {**_BASE_HEADERS, "x-a2a-tenant": "red"},
            b"",
            alice,
        )
        assert status == 404

        status, _, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**_BASE_HEADERS, "X-A2A-Tenant": "blue"},
            _rpc("SendMessage", {**_USER_MESSAGE, "tenant": "green"}),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        payload_wins = decode_json(payload)
        assert "result" in payload_wins

        status, _, payload = await handler.handle_request(
            "GET",
            "/rest/green/tasks",
            {**_BASE_HEADERS, "X-A2A-Tenant": "blue"},
            b"",
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        listed_ids = [t.id for t in ParseDict(decode_json(payload), proto.ListTasksResponse()).tasks]
        assert green_task.id in listed_ids

        status, _, payload = await handler.handle_request(
            "POST",
            "/rest/red/message:send",
            {**_BASE_HEADERS, "X-A2A-Tenant": "green"},
            encode_json_bytes({**_USER_MESSAGE, "tenant": "green"}),
            alice,
        )
        assert status == 400 and isinstance(payload, bytes)
        assert "Conflicting tenant selectors" in decode_json(payload)["error"]["message"]

        status, _, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**_BASE_HEADERS, "X-A2A-Tenant": "blue"},
            _rpc("SendMessage", _USER_MESSAGE),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32602

        status, _, payload = await handler.handle_request(
            "GET",
            "/rest/tasks",
            {**_BASE_HEADERS, "X-A2A-Tenant": "green"},
            b"",
            None,
        )
        assert status == 400 and isinstance(payload, bytes)
        assert "Tenant is unavailable" in decode_json(payload)["error"]["message"]
    finally:
        await service.aclose()


async def test_a2a_tenant_header_disabled_when_none_and_supports_custom_header_name() -> None:
    """Setting tenant_header=None disables fallback completely; custom names match case-insensitively."""
    disabled_service = A2AService(A2AConfig(path="/rpc", tenant_header=None))
    custom_service = A2AService(A2AConfig(path="/rpc", tenant_header="X-Org-Tenant"))
    try:
        disabled_handler = A2AHttpHandler(disabled_service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        custom_handler = A2AHttpHandler(custom_service, bindings=A2ABindingsConfig(http_json_path="/rest"))
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))

        status, _, payload = await disabled_handler.handle_request(
            "POST",
            "/rpc",
            {**_BASE_HEADERS, "X-A2A-Tenant": "forbidden-tenant"},
            _rpc("SendMessage", _USER_MESSAGE),
            alice,
        )
        assert status == 200 and isinstance(payload, bytes)
        assert "result" in decode_json(payload)

        status, _, payload = await custom_handler.handle_request(
            "GET",
            "/rest/tasks",
            {**_BASE_HEADERS, "x-org-tenant": "blue"},
            b"",
            alice,
        )
        assert status == 400 and isinstance(payload, bytes)
        assert "Tenant is unavailable" in decode_json(payload)["error"]["message"]

        status, _, payload = await custom_handler.handle_request(
            "GET",
            "/rest/tasks",
            {**_BASE_HEADERS, "X-ORG-TENANT": "red"},
            b"",
            alice,
        )
        assert status == 200
    finally:
        await disabled_service.aclose()
        await custom_service.aclose()


async def test_native_a2a_mount_applies_agent_card_route_opt_without_hardcoding_csrf() -> None:
    """A2AHttpHandler.mount applies agent_card_route_opt strictly on the Agent Card route."""
    default_service = A2AService(A2AConfig(agent_card=AgentCard(name="DefaultOpt")))
    custom_service = A2AService(
        A2AConfig(
            agent_card=AgentCard(name="CustomOpt"),
            agent_card_route_opt={"exclude_from_auth": True, "card_scope": "public"},
        )
    )
    try:
        default_app = Vertebra()
        A2AHttpHandler(default_service, bindings=A2ABindingsConfig()).mount(default_app)
        default_card_routes = [r for r in default_app.routes if r.path == "/.well-known/agent-card.json"]
        assert default_card_routes
        for route in default_card_routes:
            assert "exclude_from_csrf" not in route.opt
            assert route.opt == {}

        custom_app = Vertebra()
        A2AHttpHandler(custom_service, bindings=A2ABindingsConfig()).mount(custom_app)
        custom_card_routes = [r for r in custom_app.routes if r.path == "/.well-known/agent-card.json"]
        assert custom_card_routes
        for route in custom_card_routes:
            assert route.opt == {"exclude_from_auth": True, "card_scope": "public"}
        rpc_routes = [r for r in custom_app.routes if r.path == "/a2a"]
        assert rpc_routes
        for route in rpc_routes:
            assert "card_scope" not in route.opt
            assert "exclude_from_auth" not in route.opt
    finally:
        await default_service.aclose()
        await custom_service.aclose()


async def test_a2a_tenant_header_fallback_and_auth_on_v03_rpc_and_rest() -> None:
    """Apply X-A2A-Tenant fallback and authorize_tenant identically on A2A 0.3 JSON-RPC and REST."""
    allowed_pairs = {("alice", "red"), ("alice", "green")}

    async def authorize_tenant(ctx: AgentContext, tenant: str) -> bool:
        return (ctx.identity.user_id, tenant) in allowed_pairs

    service = A2AService(A2AConfig(path="/rpc", agent_card=AgentCard(name="TenantV03")))
    try:
        handler = A2AHttpHandler(
            service,
            bindings=A2ABindingsConfig(http_json_path="/rest", authorize_tenant=authorize_tenant),
        )
        alice = AgentContext(CallerIdentity(user_id="alice", tenant_id="red", auth_scheme="jwt"))
        v03_headers = {"host": "agent.test", "a2a-version": "0.3"}
        v03_msg = {"message": {"role": "user", "messageId": "m-v03", "parts": [{"kind": "text", "text": "hello"}]}}
        v03_rest_msg = {"request": {"role": "ROLE_USER", "messageId": "m-v03-rest", "content": [{"text": "hello"}]}}

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**v03_headers, "X-A2A-Tenant": "green"},
            _rpc("message/send", v03_msg),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rpc_task_id = decode_json(payload)["result"]["id"]

        status, meta, payload = await handler.handle_request(
            "GET",
            f"/rest/v1/tasks/{rpc_task_id}",
            {**v03_headers, "x-a2a-tenant": "green"},
            b"",
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["id"] == rpc_task_id

        status, meta, _ = await handler.handle_request(
            "GET",
            f"/rest/v1/tasks/{rpc_task_id}",
            {**v03_headers, "x-a2a-tenant": "red"},
            b"",
            alice,
        )
        assert status == 404 and meta["A2A-Version"] == "0.3"

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rpc",
            {**v03_headers, "X-A2A-Tenant": "blue"},
            _rpc("message/send", v03_msg),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        assert decode_json(payload)["error"]["code"] == -32602

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rest/v1/message:send",
            {**v03_headers, "X-A2A-Tenant": "green"},
            encode_json_bytes(v03_rest_msg),
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
        rest_task_id = decode_json(payload)["task"]["id"]
        status, meta, _ = await handler.handle_request(
            "GET",
            f"/rest/v1/tasks/{rest_task_id}",
            {**v03_headers, "X-A2A-Tenant": "green"},
            b"",
            alice,
        )
        assert status == 200 and meta["A2A-Version"] == "0.3"

        status, meta, payload = await handler.handle_request(
            "POST",
            "/rest/v1/message:send",
            {**v03_headers, "X-A2A-Tenant": "blue"},
            encode_json_bytes(v03_rest_msg),
            alice,
        )
        assert status == 400 and meta["A2A-Version"] == "0.3" and isinstance(payload, bytes)
    finally:
        await service.aclose()
