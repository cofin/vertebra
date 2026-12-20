"""Unit tests for Oracle APEX session management, islands, offline sync, federation, and MCP/A2A gateway."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

import vertebra.extensions.apex as apex_mod
from tests.unit._wire import StubRequester, WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, HttpResponse
from vertebra.agent.confirmation import AsyncConfirmationGate as RuntimeAsyncConfirmationGate
from vertebra.agent.confirmation import SyncConfirmationGate as RuntimeSyncConfirmationGate
from vertebra.extensions.apex import (
    ApexAccessPolicy,
    ApexFederatedQuery,
    ApexFederatedSource,
    ApexGateway,
    ApexHandoffClaims,
    ApexIslandRegistry,
    ApexIslandSpec,
    ApexOfflineMutation,
    ApexOfflineSyncEngine,
    ApexOpenAPIGenerator,
    ApexPageToolSpec,
    ApexSessionAuth,
    ApexSessionContext,
    AsyncConfirmationGate,
    DualityViewMCPHandler,
    DualityViewSpec,
    OracleSessionManager,
    ORDSMCPSynthesizer,
    ORDSRestTransport,
    SyncConfirmationGate,
)
from vertebra.extensions.apex import gateway as apex_gateway_mod
from vertebra.extensions.apex.gateway import AsyncConfirmationGate as GatewayAsyncConfirmationGate
from vertebra.extensions.apex.gateway import SyncConfirmationGate as GatewaySyncConfirmationGate
from vertebra.framework.realtime.live import LiveState
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.serializers import decode_json, encode_json_bytes


class FakeOracleConn:
    """In-memory mock of an async python-oracledb Thin connection."""

    __slots__ = ("action", "client_identifier", "ecid", "econtext_id", "executed", "module")

    def __init__(self) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.ecid: str | None = None
        self.econtext_id: str | None = None
        self.client_identifier: str | None = None
        self.executed: list[tuple[str, Any]] = []

    async def execute(
        self,
        statement: str,
        parameters: dict[str, Any] | list[Any] | None = None,
    ) -> None:
        self.executed.append((statement, parameters))


class FakeOraclePool:
    """In-memory mock of an async python-oracledb connection pool."""

    __slots__ = ("conn",)

    def __init__(self) -> None:
        self.conn = FakeOracleConn()

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator[FakeOracleConn]:
        yield self.conn


class OrderLiveState(LiveState):
    """Reactive LiveState model bound to Oracle APEX page items."""

    order_id: str = ""
    status: str = "DRAFT"


async def test_oracle_session_manager_attach_vpd_and_guaranteed_detach() -> None:
    """Verify OracleSessionManager attaches VPD + APEX session state and detaches on exit."""
    pool = FakeOraclePool()
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987654321,
        app_user="CODY.FINCHER",
        workspace_id=1001,
        client_info="vertebra-edge",
        vpd_context={"APEX_TENANT_CTX": {"TENANT_ID": "ACME", "REGION": "US_WEST"}},
        page_items={"P12_ORDER_ID": "45001"},
    )
    async with OracleSessionManager.acquire_scoped(
        pool,
        ctx,
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        module="VertebraAPEX",
        action="order.approve",
    ) as conn:
        assert conn.module == "VertebraAPEX"
        assert conn.action == "order.approve"
        assert conn.client_identifier == "CODY.FINCHER"
        assert conn.ecid == "4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7"
        assert conn.econtext_id == "4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7"

    assert len(pool.conn.executed) == 2
    attach_sql, attach_binds = pool.conn.executed[0]
    assert "DBMS_SESSION.SET_IDENTIFIER(:app_user);" in attach_sql
    assert "APEX_UTIL.SET_SECURITY_GROUP_ID(p_security_group_id => :workspace_id);" in attach_sql
    assert "DBMS_APPLICATION_INFO.SET_CLIENT_INFO(:client_info);" in attach_sql
    assert "DBMS_SESSION.SET_CONTEXT(" in attach_sql
    assert "APEX_SESSION.ATTACH" in attach_sql
    assert "APEX_UTIL.SET_SESSION_STATE" in attach_sql
    assert attach_binds["workspace_id"] == 1001
    assert attach_binds["vpd_ns_0"] == "APEX_TENANT_CTX"
    assert attach_binds["vpd_val_0"] == "ACME"

    detach_sql, detach_binds = pool.conn.executed[1]
    assert "APEX_SESSION.DETACH;" in detach_sql
    assert "DBMS_SESSION.CLEAR_IDENTIFIER;" in detach_sql
    assert "DBMS_SESSION.CLEAR_CONTEXT(:vpd_ns_0, NULL, :vpd_attr_0);" in detach_sql
    assert "DBMS_SESSION.CLEAR_CONTEXT(:vpd_ns_1, NULL, :vpd_attr_1);" in detach_sql
    assert detach_binds == {
        "vpd_ns_0": "APEX_TENANT_CTX",
        "vpd_attr_0": "TENANT_ID",
        "vpd_ns_1": "APEX_TENANT_CTX",
        "vpd_attr_1": "REGION",
    }
    assert pool.conn.client_identifier is None
    assert pool.conn.ecid is None


def test_apex_session_auth_handoff_token_verification_and_expiry() -> None:
    """Verify ApexSessionAuth signs, verifies, and enforces expiry on APEX-to-Vertebra handoff tokens."""
    auth = ApexSessionAuth("apex-shared-secret-key")
    claims = ApexHandoffClaims(
        app_id=105,
        page_id=12,
        session_id=987654321,
        app_user="CODY.FINCHER",
        exp=2000,
        workspace_id=1001,
        roles=("APEX_APPROVER",),
        page_items={"P12_ORDER_ID": "45001"},
    )
    token = auth.issue_handoff_token(claims)
    verified = auth.verify_handoff_token(token, now_epoch=1500)
    assert verified is not None
    assert verified.app_user == "CODY.FINCHER"
    assert verified.roles == ("APEX_APPROVER",)

    expired = auth.verify_handoff_token(token, now_epoch=2000)
    assert expired is None

    tampered = f"{token[:-4]}dead"
    assert auth.verify_handoff_token(tampered, now_epoch=1500) is None

    ctx = auth.authenticate_headers({"X-APEX-Handoff-Token": token}, now_epoch=1500)
    assert ctx is not None
    assert ctx.app_id == 105
    assert ctx.workspace_id == 1001
    assert ctx.roles == ("APEX_APPROVER",)
    assert ctx.page_items["P12_ORDER_ID"] == "45001"


def test_apex_island_registry_and_live_state_two_way_sync() -> None:
    """Verify ApexIslandRegistry renders <vertebra-island> mounts and syncs page items with LiveState."""
    registry = ApexIslandRegistry()
    spec = ApexIslandSpec(
        component_name="OrderInspectorIsland",
        region_static_id="order_inspector_region",
        live_channel="apex:order:45001",
        bound_page_items=("P12_ORDER_ID", "P12_STATUS"),
        props={"theme": "redwood"},
    )
    registry.register(spec)
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987654321,
        app_user="CODY.FINCHER",
        page_items={"P12_ORDER_ID": "45001", "P12_STATUS": "PENDING"},
    )
    rendered = registry.render_island_html("order_inspector_region", ctx)
    assert 'data-component="OrderInspectorIsland"' in rendered
    assert 'data-region-id="order_inspector_region"' in rendered
    assert 'data-live-channel="apex:order:45001"' in rendered
    assert 'data-bound-items="P12_ORDER_ID,P12_STATUS"' in rendered
    assert "45001" in rendered

    live = OrderLiveState()
    updated_fields = ApexIslandRegistry.sync_context_to_live_state(
        ctx,
        live,
        item_to_field_map={"P12_ORDER_ID": "order_id", "P12_STATUS": "status"},
    )
    assert updated_fields == ["order_id", "status"]
    assert live.order_id == "45001"
    assert live.status == "PENDING"

    live.status = "APPROVED"
    updated_ctx = ApexIslandRegistry.sync_live_state_to_context(
        live,
        ctx,
        field_to_item_map={"order_id": "P12_ORDER_ID", "status": "P12_STATUS"},
    )
    assert updated_ctx.page_items["P12_STATUS"] == "APPROVED"


async def test_apex_offline_sync_engine_hlc_lww_and_etag_conflicts() -> None:
    """Verify ApexOfflineSyncEngine reconciles offline APEX mutations with HLC watermarks and ETags."""
    pool = FakeOraclePool()
    row_events: list[str] = []

    async def handle_row(_ctx: ApexSessionContext, mutation: ApexOfflineMutation) -> bool:
        row_events.append(mutation.mutation_id)
        return True

    engine = ApexOfflineSyncEngine(row_handler=handle_row)
    engine.register_etag("orders_ig:mut-etag-conflict", "etag-v2")
    engine.register_etag("orders_ig:mut-row-ok", "etag-row-v1")
    engine.record_server_item_write("P12_STALE_ITEM", hlc_timestamp=5000)

    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987654321,
        app_user="CODY.FINCHER",
        page_items={"P12_STATUS": "DRAFT", "P12_STALE_ITEM": "SERVER_NEW"},
    )
    live = OrderLiveState()
    mutations = [
        ApexOfflineMutation(
            mutation_id="mut-1",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=6000,
            item_name="P12_STATUS",
            value="SUBMITTED",
        ),
        ApexOfflineMutation(
            mutation_id="mut-stale",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=4000,
            item_name="P12_STALE_ITEM",
            value="CLIENT_OLD",
        ),
        ApexOfflineMutation(
            mutation_id="mut-etag-conflict",
            region_id="orders_ig",
            operation="duality_patch",
            hlc_timestamp=7000,
            value={"orderId": 45001},
            etag="etag-v1",
        ),
        ApexOfflineMutation(
            mutation_id="mut-row-ok",
            region_id="orders_ig",
            operation="row_upsert",
            hlc_timestamp=8000,
            value={"orderId": 45001, "qty": 5},
            etag="etag-row-v1",
        ),
    ]
    result = await engine.sync_batch(ctx, mutations, pool=pool, live_state=live)
    assert result.applied_ids == ("mut-1", "mut-row-ok")
    assert result.conflict_ids == ("mut-stale", "mut-etag-conflict")
    assert result.updated_context.page_items["P12_STATUS"] == "SUBMITTED"
    assert result.updated_context.page_items["P12_STALE_ITEM"] == "SERVER_NEW"
    assert row_events == ["mut-row-ok"]
    assert len(pool.conn.executed) == 3
    attach_sql, attach_binds = pool.conn.executed[0]
    assert "APEX_SESSION.ATTACH" in attach_sql
    assert attach_binds["item_k_0"] == "P12_STATUS"
    assert attach_binds["item_v_0"] == "DRAFT"

    sync_sql, sync_binds = pool.conn.executed[1]
    assert "APEX_UTIL.SET_SESSION_STATE(:item_k_0, :item_v_0);" in sync_sql
    assert sync_binds == {"item_k_0": "P12_STATUS", "item_v_0": "SUBMITTED"}

    detach_sql, _ = pool.conn.executed[2]
    assert "APEX_SESSION.DETACH;" in detach_sql


def test_apex_federated_query_plan_with_session_bindings() -> None:
    """Verify ApexFederatedQuery registers multi-engine sources and injects APEX session bindings."""
    federated = ApexFederatedQuery()
    federated.register_source(ApexFederatedSource(alias="APEX_ORDERS", uri="oracle://orders_dv", format="oracle"))
    federated.register_source(
        ApexFederatedSource(
            alias="ARCHIVE_SHIPMENTS",
            uri="gs://warehouse/shipments.parquet",
            format="parquet",
        )
    )
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987654321,
        app_user="CODY.FINCHER",
        page_items={"P12_WAREHOUSE_ID": "WH_WEST"},
    )
    plan = federated.build_federated_plan(
        ctx,
        "SELECT o.order_id, s.tracking_no FROM APEX_ORDERS o JOIN ARCHIVE_SHIPMENTS s ON o.id = s.order_id",
    )
    assert plan["referenced_tables"] == ["APEX_ORDERS", "ARCHIVE_SHIPMENTS"]
    assert plan["session_binds"]["APP_USER"] == "CODY.FINCHER"
    assert plan["session_binds"]["P12_WAREHOUSE_ID"] == "WH_WEST"


async def test_apex_gateway_policy_page_tools_and_confirmation_gate() -> None:
    """Verify ApexGateway exposes APEX page tools and enforces ApexAccessPolicy + AsyncConfirmationGate."""
    pool = FakeOraclePool()
    gate = AsyncConfirmationGate()
    gateway = ApexGateway(
        agent_name="apex-order-agent",
        endpoint_url="https://agents.example.com/a2a",
        confirmation_gate=gate,
    )
    page_tool = ApexPageToolSpec(
        app_id=105,
        page_id=12,
        process_name="APPROVE_ORDER",
        package_procedure="APEX_ORDER_PKG.APPROVE",
        description="Approve an order from APEX Page 12",
        is_mutating=True,
        page_items=("P12_ORDER_ID",),
    )
    registered_tool = gateway.register_page_tool(page_tool, dry_run=True)
    assert registered_tool.name == "apex_p12_approve_order"
    assert len(gateway.build_agent_card().skills) == 1

    policy = ApexAccessPolicy(
        principal_email="buyer@example.com",
        app_id=105,
        workspace_id=1001,
        authorization_schemes=("IS_ORDER_APPROVER",),
        max_mutation_amount=50000.0,
        allowed_targets=("APEX_ORDER_PKG", "ORDS_ORDERS"),
    )
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=111222,
        app_user="BUYER",
    )

    pending = await gateway.execute_plsql_process(
        pool,
        policy,
        ctx,
        "APEX_ORDER_PKG.APPROVE",
        {"p_order_id": 45001},
        is_mutating=True,
        amount=12000.0,
        required_scheme="IS_ORDER_APPROVER",
    )
    assert pending["status"] == "confirmation_required"
    assert len(pool.conn.executed) == 0

    await gateway.confirmation_gate.approve(
        "tok-approve-45001",
        target="APEX_ORDER_PKG.APPROVE",
        payload={"p_order_id": 45001},
    )
    executed = await gateway.execute_plsql_process(
        pool,
        policy,
        ctx,
        "APEX_ORDER_PKG.APPROVE",
        {"p_order_id": 45001},
        is_mutating=True,
        amount=12000.0,
        required_scheme="IS_ORDER_APPROVER",
        confirmation_token="tok-approve-45001",
    )
    assert executed["status"] == "executed"
    assert len(pool.conn.executed) == 3
    assert "APEX_ORDER_PKG.APPROVE" in pool.conn.executed[1][0]

    replayed = await gateway.execute_plsql_process(
        pool,
        policy,
        ctx,
        "APEX_ORDER_PKG.APPROVE",
        {"p_order_id": 45001},
        is_mutating=True,
        amount=12000.0,
        required_scheme="IS_ORDER_APPROVER",
        confirmation_token="tok-approve-45001",
    )
    assert replayed["status"] == "confirmation_required"

    with pytest.raises(PermissionError, match="Missing APEX authorization scheme"):
        await gateway.execute_plsql_process(
            pool,
            policy,
            ctx,
            "APEX_ORDER_PKG.APPROVE",
            {"p_order_id": 45001},
            required_scheme="IS_EXECUTIVE_APPROVER",
        )

    with pytest.raises(ValueError, match="Invalid PL/SQL package procedure identifier"):
        await gateway.execute_plsql_process(pool, policy, ctx, "ORDER_DOC; DROP TABLE", {})

    with pytest.raises(ValueError, match="Invalid PL/SQL bind variable identifier"):
        await gateway.execute_plsql_process(pool, policy, ctx, "APEX_ORDER_PKG.APPROVE", {"bad-bind": 1})

    with pytest.raises(UnsupportedBackendError, match="requires ords_base_url or an explicit ords_transport"):
        await gateway.execute_ords_rest(policy, "ORDS_ORDERS", {"id": 1}, bearer_token="test-token-placeholder")


def test_apex_confirmation_gate_unification_wildcard_and_owner_isolation() -> None:
    """Verify APEX uses runtime confirmation gates with single-use target/wildcard and owner isolation."""
    assert AsyncConfirmationGate is RuntimeAsyncConfirmationGate
    assert GatewayAsyncConfirmationGate is RuntimeAsyncConfirmationGate
    assert SyncConfirmationGate is RuntimeSyncConfirmationGate
    assert GatewaySyncConfirmationGate is RuntimeSyncConfirmationGate

    gate = SyncConfirmationGate()
    assert gate.approve("tok-wild", target="*") is True
    assert gate.is_approved("tok-wild", target="ANY_PKG.PROC", payload={"x": 1}) is True
    assert gate.consume("tok-wild", target="ANY_PKG.PROC", payload={"x": 1}) is True
    assert gate.consume("tok-wild", target="ANY_PKG.PROC", payload={"x": 1}) is False

    assert (
        gate.approve("tok-scoped", target="APEX_ORDER_PKG.APPROVE", payload={"id": 42}, owner_id="acme:alice") is True
    )
    assert (
        gate.is_approved("tok-scoped", target="APEX_ORDER_PKG.APPROVE", payload={"id": 42}, owner_id="acme:bob")
        is False
    )
    assert gate.consume("tok-scoped", target="APEX_ORDER_PKG.APPROVE", payload={"id": 42}, owner_id="acme:bob") is False
    assert (
        gate.consume("tok-scoped", target="APEX_ORDER_PKG.APPROVE", payload={"id": 99}, owner_id="acme:alice") is False
    )
    assert (
        gate.consume("tok-scoped", target="apex_order_pkg.approve", payload={"id": 42}, owner_id="acme:alice") is True
    )
    assert (
        gate.consume("tok-scoped", target="APEX_ORDER_PKG.APPROVE", payload={"id": 42}, owner_id="acme:alice") is False
    )

    ticket = gate.request_confirmation("drop_table", "call-9", {"table": "orders"}, owner_id="acme:alice")
    assert gate.approve(ticket.token, owner_id="acme:bob") is False
    assert gate.approve(ticket.token, owner_id="acme:alice") is True
    assert gate.consume(ticket.token, target="drop_table", payload={"table": "orders"}, owner_id="acme:bob") is False
    assert gate.consume(ticket.token, target="drop_table", payload={"table": "orders"}, owner_id="acme:alice") is True
    assert gate.consume(ticket.token, target="drop_table", payload={"table": "orders"}, owner_id="acme:alice") is False


def test_ords_openapi_and_duality_view_generator() -> None:
    """Verify ApexOpenAPIGenerator converts ORDS OpenAPI and 26ai Duality Views into MCP/A2A specs."""
    with pytest.raises(ValueError, match="Invalid APEX page item identifier"):
        ApexSessionContext(app_id=105, page_id=1, session_id=1, app_user="ADMIN", page_items={"BAD;ITEM": "1"})

    generator = ApexOpenAPIGenerator("https://adb.example.com/ords/hr")
    generator.load_ords_openapi(
        "hr",
        {
            "paths": {
                "/employees/{id}": {
                    "get": {
                        "operationId": "get_employee",
                        "summary": "Get HR employee",
                        "parameters": [
                            {"name": "id", "in": "path", "required": True, "schema": {"type": "integer"}},
                        ],
                    }
                }
            }
        },
    )
    generator.register_duality_view(DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS"))
    tools = generator.to_mcp_tools()
    skills = generator.to_a2a_skills()
    assert len(tools) == 2
    assert len(skills) == 2
    assert tools[0].name == "get_employee"
    assert "id" in tools[0].input_schema["properties"]
    assert tools[1].name == "duality_order_dv"


async def test_oracle_session_manager_trusted_package_and_evict_on_failed_detach() -> None:
    """Verify OracleSessionManager supports trusted context procedures, set_session_attrs, and detach eviction."""

    class _NativeLikeOracleConn:
        def __init__(self, *, fail_detach: bool = False) -> None:
            self.fail_detach = fail_detach
            self.module: str | None = None
            self.action: str | None = None
            self.ecid: str | None = None
            self.econtext_id: str | None = None
            self.client_identifier: str | None = None
            self.executed: list[tuple[str, Any]] = []
            self.staged_attrs: list[dict[str, str | None]] = []
            self.evicted = False

        def set_session_attrs(
            self,
            *,
            client_identifier: str | None = None,
            module: str | None = None,
            action: str | None = None,
            ecid: str | None = None,
        ) -> None:
            self.staged_attrs.append(
                {
                    "client_identifier": client_identifier,
                    "module": module,
                    "action": action,
                    "ecid": ecid,
                }
            )

        async def execute(
            self,
            statement: str,
            parameters: dict[str, Any] | list[Any] | None = None,
        ) -> None:
            self.executed.append((statement, parameters))
            if self.fail_detach and "APEX_SESSION.DETACH" in statement:
                raise RuntimeError("ORA-03113: detach failed")

        async def evict_connection(self) -> None:
            self.evicted = True

    class _NativeLikePool:
        def __init__(self, *, fail_detach: bool = False) -> None:
            self.conn = _NativeLikeOracleConn(fail_detach=fail_detach)

        @asynccontextmanager
        async def acquire(self) -> AsyncGenerator[_NativeLikeOracleConn]:
            yield self.conn

    ctx = ApexSessionContext(
        app_id=200,
        page_id=5,
        session_id=123456,
        app_user="ADMIN",
        vpd_context={"APEX_TENANT_CTX": {"TENANT_ID": "ACME"}},
    )
    ok_pool = _NativeLikePool(fail_detach=False)
    async with OracleSessionManager.acquire_scoped(
        ok_pool,
        ctx,
        trace_id="trace-1",
        span_id="span-2",
        context_package_proc="APEX_CTX_PKG.SET_VAL",
        context_clear_proc="APEX_CTX_PKG.CLEAR_VAL",
    ):
        assert ok_pool.conn.staged_attrs == [
            {
                "client_identifier": "ADMIN",
                "module": "Vertebra",
                "action": "apex.request",
                "ecid": "trace-1:span-2",
            }
        ]
    assert ok_pool.conn.evicted is False
    assert len(ok_pool.conn.executed) == 2
    attach_sql, attach_binds = ok_pool.conn.executed[0]
    assert "APEX_CTX_PKG.SET_VAL(:vpd_ns_0, :vpd_attr_0, :vpd_val_0);" in attach_sql
    assert "DBMS_SESSION.SET_CONTEXT" not in attach_sql
    assert attach_binds["vpd_ns_0"] == "APEX_TENANT_CTX"
    assert attach_binds["vpd_attr_0"] == "TENANT_ID"
    assert attach_binds["vpd_val_0"] == "ACME"

    detach_sql, detach_binds = ok_pool.conn.executed[1]
    assert "APEX_CTX_PKG.CLEAR_VAL(:vpd_ns_0, :vpd_attr_0);" in detach_sql
    assert detach_binds == {"vpd_ns_0": "APEX_TENANT_CTX", "vpd_attr_0": "TENANT_ID"}

    bad_pool = _NativeLikePool(fail_detach=True)
    with pytest.raises(RuntimeError, match="ORA-03113: detach failed"):
        async with OracleSessionManager.acquire_scoped(
            bad_pool,
            ctx,
            context_package_proc="APEX_CTX_PKG.SET_VAL",
            context_clear_proc="APEX_CTX_PKG.CLEAR_VAL",
        ):
            pass
    assert bad_pool.conn.evicted is True
    assert bad_pool.conn.client_identifier is None
    assert bad_pool.conn.ecid is None


def test_ords_rest_transport_clean_break_export() -> None:
    """Verify ORDSRestTransport is exported with canonical uppercase ORDS casing and zero legacy alias."""
    assert ORDSRestTransport is apex_gateway_mod.ORDSRestTransport
    assert "ORDSRestTransport" in apex_mod.__all__
    assert "ORDSRestTransport" in apex_gateway_mod.__all__
    assert not hasattr(apex_mod, "OrdsRestTransport")
    assert not hasattr(apex_gateway_mod, "OrdsRestTransport")


@pytest.mark.parametrize(
    ("ords_base_url", "service_alias", "expected_url"),
    [
        ("https://ords.example.com/ords/hr/", "/orders/approve", "https://ords.example.com/ords/hr/orders/approve"),
        ("https://ords.example.com/ords/hr", "orders/approve", "https://ords.example.com/ords/hr/orders/approve"),
        (None, "https://ords.example.com/ords/hr/orders/approve", "https://ords.example.com/ords/hr/orders/approve"),
        (None, "http://127.0.0.1:8080/ords/hr/orders", "http://127.0.0.1:8080/ords/hr/orders"),
    ],
)
async def test_apex_gateway_execute_ords_rest_default_http_transport_urls(
    ords_base_url: str | None,
    service_alias: str,
    expected_url: str,
) -> None:
    """Verify ApexGateway resolves ORDS URLs and dispatches POST requests via AsyncHttpRequester."""
    stub = StubRequester(
        lambda *_args: HttpResponse(
            200,
            [("content-type", "application/json")],
            encode_json_bytes({"orderId": 45001, "status": "APPROVED"}),
        )
    )
    gateway = ApexGateway(
        agent_name="apex-order-agent",
        endpoint_url="https://agents.example.com/a2a",
        ords_base_url=ords_base_url,
        http_client=stub,
    )
    policy = ApexAccessPolicy(
        principal_email="buyer@example.com",
        app_id=105,
        workspace_id=1001,
        allowed_targets=(service_alias,),
    )
    ctx = ApexSessionContext(app_id=105, page_id=12, session_id=777, app_user="BUYER")
    result = await gateway.execute_ords_rest(
        policy,
        service_alias,
        {"order_id": 45001},
        bearer_token="test-token-placeholder",
        context=ctx,
    )
    assert result == {"orderId": 45001, "status": "APPROVED"}
    assert len(stub.calls) == 1
    method, url, raw_headers, body = stub.calls[0]
    headers = dict(raw_headers)
    assert method == "POST"
    assert url == expected_url
    assert headers["Authorization"] == "Bearer test-token-placeholder"
    assert headers["Content-Type"] == "application/json"
    assert headers["Accept"] == "application/json"
    assert headers["X-APEX-App-Id"] == "105"
    assert headers["X-APEX-Workspace-Id"] == "1001"
    assert headers["X-APEX-Session-Id"] == "777"
    assert headers["X-APEX-User"] == "BUYER"
    assert decode_json(body) == {"order_id": 45001}
    await gateway.aclose()


@pytest.mark.parametrize(
    ("status", "content", "expected"),
    [
        (200, encode_json_bytes([1, 2, 3]), {"data": [1, 2, 3]}),
        (204, b"", {}),
    ],
)
async def test_apex_gateway_execute_ords_rest_payload_shapes(
    status: int,
    content: bytes,
    expected: dict[str, Any],
) -> None:
    """Verify non-dict JSON and empty bodies are normalized cleanly by execute_ords_rest."""
    stub = StubRequester(lambda *_args: HttpResponse(status, [], content))
    gateway = ApexGateway(
        agent_name="apex-order-agent",
        endpoint_url="https://agents.example.com/a2a",
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
    )
    policy = ApexAccessPolicy(
        principal_email="buyer@example.com",
        app_id=105,
        allowed_targets=("orders",),
    )
    assert (
        await gateway.execute_ords_rest(policy, "orders", {"id": 1}, bearer_token="test-token-placeholder") == expected
    )


@pytest.mark.parametrize("status", [400, 403, 500])
async def test_apex_gateway_execute_ords_rest_http_errors(status: int) -> None:
    """Verify HTTP status >= 400 raises RuntimeError from default ORDS transport."""
    stub = StubRequester(lambda *_args: HttpResponse(status, [], b"error-body"))
    gateway = ApexGateway(
        agent_name="apex-order-agent",
        endpoint_url="https://agents.example.com/a2a",
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
    )
    policy = ApexAccessPolicy(
        principal_email="buyer@example.com",
        app_id=105,
        allowed_targets=("orders",),
    )
    with pytest.raises(RuntimeError, match=f"returned HTTP {status}"):
        await gateway.execute_ords_rest(policy, "orders", {"id": 1}, bearer_token="test-token-placeholder")


async def test_apex_gateway_custom_ords_transport_precedence() -> None:
    """Verify explicit ords_transport overrides default AsyncHttpClient transport."""
    stub = StubRequester(lambda *_args: HttpResponse(500))
    custom_calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []

    async def custom_transport(alias: str, payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        custom_calls.append((alias, payload, headers))
        return {"custom": True, "alias": alias}

    gateway = ApexGateway(
        agent_name="apex-order-agent",
        endpoint_url="https://agents.example.com/a2a",
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
        ords_transport=custom_transport,
    )
    policy = ApexAccessPolicy(
        principal_email="buyer@example.com",
        app_id=105,
        allowed_targets=("orders",),
    )
    result = await gateway.execute_ords_rest(policy, "orders", {"id": 7}, bearer_token="test-token-placeholder")
    assert result == {"custom": True, "alias": "orders"}
    assert len(custom_calls) == 1
    assert stub.calls == []
    assert gateway._owned_http_client is None


async def test_duality_view_handler_default_http_transport() -> None:
    """Verify DualityViewMCPHandler performs real GET/PUT HTTP requests through AsyncHttpRequester."""
    spec = DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS", etag_checked=True)

    def handle(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        if method == "GET":
            return HttpResponse(200, [], encode_json_bytes({"orderId": 45001, "url": url}))
        if method == "PUT":
            return HttpResponse(
                200, [], encode_json_bytes({"updated": True, "headers": dict(headers), "body": decode_json(body)})
            )
        return HttpResponse(404, [], b"not found")

    stub = StubRequester(handle)
    handler = DualityViewMCPHandler("https://ords.example.com/ords/hr/", spec, http_client=stub)

    got = await handler.get_document(45001)
    assert got == {"orderId": 45001, "url": "https://ords.example.com/ords/hr/duality/ORDER_DV/45001"}

    put = await handler.put_document(45001, {"status": "APPROVED"}, etag="etag-1")
    assert put["updated"] is True
    assert put["headers"]["If-Match"] == "etag-1"
    assert put["headers"]["Content-Type"] == "application/json"
    assert put["body"] == {"status": "APPROVED"}
    assert len(stub.calls) == 2

    error_stub = StubRequester(lambda *_args: HttpResponse(412, [], b"etag mismatch"))
    error_handler = DualityViewMCPHandler("https://ords.example.com/ords/hr", spec, http_client=error_stub)
    with pytest.raises(RuntimeError, match="HTTP 412"):
        await error_handler.put_document(45001, {"status": "APPROVED"}, etag="stale")
    await handler.aclose()


async def test_ords_mcp_synthesizer_default_http_transport() -> None:
    """Verify ORDSMCPSynthesizer executes endpoint and duality view tools via AsyncHttpRequester."""
    gen = ApexOpenAPIGenerator("https://ords.example.com/ords/hr/")
    gen.load_ords_openapi(
        "hr",
        {
            "paths": {
                "/employees/{id}": {
                    "get": {
                        "operationId": "get_employee",
                        "summary": "Get employee",
                        "parameters": [
                            {"name": "id", "in": "path", "required": True, "schema": {"type": "integer"}},
                        ],
                    },
                    "post": {
                        "operationId": "update_employee",
                        "summary": "Update employee",
                        "parameters": [
                            {"name": "id", "in": "path", "required": True, "schema": {"type": "integer"}},
                        ],
                    },
                }
            }
        },
    )
    gen.register_duality_view(DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS"))

    def handle(method: str, url: str, headers: list[tuple[str, str]], body: bytes) -> HttpResponse:
        if method == "GET" and "/employees/" in url:
            return HttpResponse(200, [], encode_json_bytes({"employeeId": 42, "url": url}))
        if method == "POST" and "/employees/" in url:
            return HttpResponse(200, [], encode_json_bytes({"saved": decode_json(body)}))
        if method == "GET" and "/duality/ORDER_DV/" in url:
            return HttpResponse(200, [], encode_json_bytes({"id": 99, "status": "OPEN"}))
        return HttpResponse(500, [], b"unexpected")

    stub = StubRequester(handle)
    synthesizer = ORDSMCPSynthesizer(gen, http_client=stub)
    tools = {tool.name: tool for tool in synthesizer.build_tools()}

    emp = await tools["get_employee"].invoke({"id": 42, "dept": "ENG"})
    assert emp == {"employeeId": 42, "url": "https://ords.example.com/ords/hr/employees/42?dept=ENG"}

    saved = await tools["update_employee"].invoke({"id": 42, "role": "STAFF"})
    assert saved == {"saved": {"role": "STAFF"}}

    dv_doc = await tools["duality_order_dv"].invoke({"id": 99})
    assert dv_doc == {"id": 99, "status": "OPEN"}
    assert len(stub.calls) == 3
    await synthesizer.aclose()


async def test_apex_owned_async_http_client_lifecycle_with_wire_server(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify default owned AsyncHttpClient executes live HTTP calls and closes cleanly on aclose."""
    for env_var in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(env_var, raising=False)

    def handle(req: WireRequest) -> WireResponse:
        if req.method == "POST" and req.target == "/ords/hr/orders":
            return WireResponse(200, chunks=(encode_json_bytes({"ok": True, "body": decode_json(req.body)}),))
        if req.method == "GET" and req.target == "/ords/hr/duality/ORDER_DV/7":
            return WireResponse(200, chunks=(encode_json_bytes({"id": 7}),))
        if req.method == "GET" and req.target == "/ords/hr/employees/5":
            return WireResponse(200, chunks=(encode_json_bytes({"id": 5}),))
        return WireResponse(404, chunks=(b"not found",))

    async with WireServer(handle) as server:
        gateway = ApexGateway(
            agent_name="apex-order-agent",
            endpoint_url="https://agents.example.com/a2a",
            ords_base_url=f"{server.url}/ords/hr",
        )
        policy = ApexAccessPolicy(principal_email="buyer@example.com", app_id=105, allowed_targets=("orders",))
        res = await gateway.execute_ords_rest(policy, "orders", {"item": "book"}, bearer_token="test-token-placeholder")
        assert res == {"ok": True, "body": {"item": "book"}}
        owned_client = gateway._owned_http_client
        assert isinstance(owned_client, AsyncHttpClient)
        was_closed_before = owned_client.closed
        assert not was_closed_before
        await gateway.aclose()
        assert owned_client.closed

        injected = AsyncHttpClient(trust_env=False)
        injected_gateway = ApexGateway(
            agent_name="apex-order-agent",
            endpoint_url="https://agents.example.com/a2a",
            ords_base_url=f"{server.url}/ords/hr",
            http_client=injected,
        )
        await injected_gateway.execute_ords_rest(
            policy, "orders", {"item": "pen"}, bearer_token="test-token-placeholder"
        )
        await injected_gateway.aclose()
        assert not injected.closed
        injected.close()

        dv_handler = DualityViewMCPHandler(
            f"{server.url}/ords/hr",
            DualityViewSpec(view_name="ORDER_DV", root_table="ORDERS"),
        )
        assert await dv_handler.get_document(7) == {"id": 7}
        await dv_handler.aclose()

        gen = ApexOpenAPIGenerator(f"{server.url}/ords/hr")
        gen.load_ords_openapi(
            "hr",
            {"paths": {"/employees/{id}": {"get": {"operationId": "get_employee"}}}},
        )
        synth = ORDSMCPSynthesizer(gen)
        emp_tool = synth.build_tools()[0]
        assert await emp_tool.invoke({"id": 5}) == {"id": 5}
        await synth.aclose()


@pytest.mark.parametrize(
    ("offset", "expected_applied", "expected_conflict"),
    [
        (0, (), ("mut-eq",)),
        (-1, (), ("mut-eq",)),
        (1, ("mut-eq",), ()),
    ],
)
async def test_apex_offline_sync_engine_strict_watermark_rejection(
    offset: int,
    expected_applied: tuple[str, ...],
    expected_conflict: tuple[str, ...],
) -> None:
    """Verify ApexOfflineSyncEngine rejects mutations with hlc_timestamp <= watermark."""
    engine = ApexOfflineSyncEngine()
    watermark = engine.record_server_item_write("P12_ITEM", hlc_timestamp=5000)
    ctx = ApexSessionContext(app_id=105, page_id=12, session_id=1, app_user="CODY.FINCHER")
    res = await engine.sync_batch(
        ctx,
        [
            ApexOfflineMutation(
                mutation_id="mut-eq",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=watermark + offset,
                item_name="P12_ITEM",
                value="UPDATED",
            )
        ],
    )
    assert res.applied_ids == expected_applied
    assert res.conflict_ids == expected_conflict


async def test_apex_offline_sync_engine_etag_bump_and_row_handler_required() -> None:
    """Verify applied mutations bump tracked ETags and non-set_item mutations reject without row_handler."""
    pool = FakeOraclePool()
    engine = ApexOfflineSyncEngine(max_tracked_entries=2)
    engine.register_etag("orders_ig:P12_STATUS", "etag-v1")
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=1,
        app_user="CODY.FINCHER",
        page_items={"P12_STATUS": "DRAFT", "P12_CLEARED": "OLD"},
    )

    first = await engine.sync_batch(
        ctx,
        [
            ApexOfflineMutation(
                mutation_id="mut-ok",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=100,
                item_name="P12_STATUS",
                value={"state": "SUBMITTED"},
                etag="etag-v1",
            ),
            ApexOfflineMutation(
                mutation_id="mut-clear",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=101,
                item_name="P12_CLEARED",
                value=None,
            ),
            ApexOfflineMutation(
                mutation_id="mut-no-handler",
                region_id="orders_ig",
                operation="row_upsert",
                hlc_timestamp=102,
                value={"id": 1},
            ),
        ],
        pool=pool,
    )
    assert first.applied_ids == ("mut-ok", "mut-clear")
    assert first.conflict_ids == ("mut-no-handler",)
    assert first.updated_context.page_items == {"P12_STATUS": '{"state":"SUBMITTED"}'}
    assert "P12_CLEARED" not in first.updated_context.page_items
    assert len(pool.conn.executed) == 3
    sync_sql, sync_binds = pool.conn.executed[1]
    assert "APEX_UTIL.SET_SESSION_STATE(:item_k_0, :item_v_0);" in sync_sql
    assert "APEX_UTIL.SET_SESSION_STATE(:item_k_1, :item_v_1);" in sync_sql
    assert sync_binds == {
        "item_k_0": "P12_STATUS",
        "item_v_0": '{"state":"SUBMITTED"}',
        "item_k_1": "P12_CLEARED",
        "item_v_1": None,
    }

    second = await engine.sync_batch(
        first.updated_context,
        [
            ApexOfflineMutation(
                mutation_id="mut-stale-etag",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=200,
                item_name="P12_STATUS",
                value="REPLAYED",
                etag="etag-v1",
            )
        ],
    )
    assert second.applied_ids == ()
    assert second.conflict_ids == ("mut-stale-etag",)

    engine.register_etag("r:k1", "e1")
    engine.register_etag("r:k2", "e2")
    engine.register_etag("r:k3", "e3")
    assert len(engine._etags) == 2
    assert list(engine._etags.keys()) == ["r:k2", "r:k3"]

    engine.record_server_item_write("P12_A", hlc_timestamp=10)
    engine.record_server_item_write("P12_B", hlc_timestamp=20)
    engine.record_server_item_write("P12_C", hlc_timestamp=30)
    assert len(engine._item_watermarks) == 2
    assert list(engine._item_watermarks.keys()) == ["P12_B", "P12_C"]


@pytest.mark.parametrize(
    ("workspace_id", "vpd_context", "expect_str_detach"),
    [
        (None, {}, True),
        (1001, {"APEX_CTX": {"TENANT": "ACME"}}, False),
    ],
)
def test_oracle_session_manager_workspace_and_default_vpd_detach(
    workspace_id: int | None,
    vpd_context: dict[str, dict[str, str]],
    expect_str_detach: bool,
) -> None:
    """Verify attach wires workspace_id and detach clears VPD attributes by default when present."""
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=99,
        app_user="CODY.FINCHER",
        workspace_id=workspace_id,
        vpd_context=vpd_context,
    )
    attach_sql, attach_binds = OracleSessionManager.build_attach_plsql(ctx)
    if workspace_id is not None:
        assert "APEX_UTIL.SET_SECURITY_GROUP_ID(p_security_group_id => :workspace_id);" in attach_sql
        assert attach_sql.index("SET_SECURITY_GROUP_ID") < attach_sql.index("APEX_SESSION.ATTACH")
        assert attach_binds["workspace_id"] == workspace_id
    else:
        assert "SET_SECURITY_GROUP_ID" not in attach_sql
        assert "workspace_id" not in attach_binds

    detach_res = OracleSessionManager.build_detach_plsql(ctx)
    if expect_str_detach:
        assert isinstance(detach_res, str)
        assert "CLEAR_CONTEXT" not in detach_res
    else:
        assert isinstance(detach_res, tuple)
        detach_sql, detach_binds = detach_res
        assert "DBMS_SESSION.CLEAR_CONTEXT(:vpd_ns_0, NULL, :vpd_attr_0);" in detach_sql
        assert detach_binds == {"vpd_ns_0": "APEX_CTX", "vpd_attr_0": "TENANT"}


@pytest.mark.parametrize(
    ("bearer_token", "expected_auth"),
    [
        ("", None),
        ("   ", None),
        ("test-token-placeholder", "Bearer test-token-placeholder"),
        ("  test-token-placeholder  ", "Bearer test-token-placeholder"),
    ],
)
async def test_apex_gateway_execute_ords_rest_bearer_header_guard(
    bearer_token: str,
    expected_auth: str | None,
) -> None:
    """Verify ApexGateway.execute_ords_rest omits Authorization when bearer_token is empty."""
    stub = StubRequester(lambda *_args: HttpResponse(200, [], encode_json_bytes({"ok": True})))
    gateway = ApexGateway(
        agent_name="apex-order-agent",
        endpoint_url="https://agents.example.com/a2a",
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
    )
    policy = ApexAccessPolicy(principal_email="buyer@example.com", app_id=105, allowed_targets=("orders",))
    res = await gateway.execute_ords_rest(policy, "orders", {"id": 1}, bearer_token=bearer_token)
    assert res == {"ok": True}
    headers = dict(stub.calls[0][2])
    assert headers.get("Authorization") == expected_auth
    await gateway.aclose()


async def test_apex_offline_sync_engine_retries_after_oracle_execute_failure() -> None:
    """Verify transient Oracle SQL failures leave watermarks, ETags, and live_state unmutated for retry."""

    class FlakyOracleConn(FakeOracleConn):
        def __init__(self) -> None:
            super().__init__()
            self.fail_offline_sync = True

        async def execute(
            self,
            statement: str,
            parameters: dict[str, Any] | list[Any] | None = None,
        ) -> None:
            if self.fail_offline_sync and "APEX_UTIL.SET_SESSION_STATE" in statement:
                self.fail_offline_sync = False
                raise RuntimeError("transient ORA-00054")
            await super().execute(statement, parameters)

    class FlakyOraclePool(FakeOraclePool):
        def __init__(self) -> None:
            self.conn = FlakyOracleConn()

    class _OfflineLiveState(LiveState):
        p12_status: str = "DRAFT"

    pool = FlakyOraclePool()
    engine = ApexOfflineSyncEngine()
    engine.register_etag("orders_ig:P12_STATUS", "etag-v1")
    ctx = ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=987654321,
        app_user="CODY.FINCHER",
        page_items={"P12_STATUS": "DRAFT"},
    )
    live = _OfflineLiveState(p12_status="DRAFT")
    mutations = [
        ApexOfflineMutation(
            mutation_id="mut-retry-1",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=500,
            item_name="P12_STATUS",
            value="SUBMITTED",
            etag="etag-v1",
        )
    ]

    with pytest.raises(RuntimeError, match="transient ORA-00054"):
        await engine.sync_batch(ctx, mutations, pool=pool, live_state=live)

    assert "P12_STATUS" not in engine._item_watermarks
    assert engine._etags["orders_ig:P12_STATUS"] == "etag-v1"
    assert live.p12_status == "DRAFT"

    retried = await engine.sync_batch(ctx, mutations, pool=pool, live_state=live)
    assert retried.applied_ids == ("mut-retry-1",)
    assert retried.conflict_ids == ()
    assert retried.updated_context.page_items["P12_STATUS"] == "SUBMITTED"
    assert live.p12_status == "SUBMITTED"
    assert engine._item_watermarks["P12_STATUS"] == 500
    assert engine._etags["orders_ig:P12_STATUS"] == "hlc:500:mut-retry-1"


class _FlakyOracleConn:
    __slots__ = ("action", "client_identifier", "ecid", "econtext_id", "executed", "fail_sync", "module")

    def __init__(self, *, fail_sync: bool = False) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.client_identifier: str | None = None
        self.ecid: str | None = None
        self.econtext_id: str | None = None
        self.executed: list[tuple[str, Any]] = []
        self.fail_sync = fail_sync

    async def execute(self, statement: str, parameters: dict[str, Any] | list[Any] | None = None) -> None:
        if self.fail_sync and "APEX_UTIL.SET_SESSION_STATE" in statement:
            self.fail_sync = False
            raise RuntimeError("transient persist failure")
        self.executed.append((statement, parameters))


class _FlakyOraclePool:
    __slots__ = ("conn",)

    def __init__(self, *, fail_sync: bool = False) -> None:
        self.conn = _FlakyOracleConn(fail_sync=fail_sync)

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator[_FlakyOracleConn]:
        yield self.conn


class _ItemLiveState(LiveState):
    p12_status: str = "DRAFT"


def _make_context() -> ApexSessionContext:
    return ApexSessionContext(
        app_id=105,
        page_id=12,
        session_id=500,
        app_user="SYNC_USER",
        page_items={"P12_STATUS": "DRAFT"},
    )


async def test_concurrent_sync_batches_with_same_etag_produce_single_write() -> None:
    """Two concurrent sync_batch calls with the same registered ETag serialize and produce exactly one write."""
    writes: list[str] = []
    entered = asyncio.Event()
    release = asyncio.Event()
    second_started = asyncio.Event()

    async def slow_row_handler(_ctx: ApexSessionContext, mutation: ApexOfflineMutation) -> bool:
        entered.set()
        await release.wait()
        writes.append(mutation.mutation_id)
        return True

    engine = ApexOfflineSyncEngine(row_handler=slow_row_handler)
    engine.register_etag("orders_ig:mut-shared", "etag-v1")
    ctx = _make_context()

    mut_a = ApexOfflineMutation(
        mutation_id="mut-shared",
        region_id="orders_ig",
        operation="row_upsert",
        hlc_timestamp=100,
        value={"qty": 2},
        etag="etag-v1",
    )
    mut_b = ApexOfflineMutation(
        mutation_id="mut-shared",
        region_id="orders_ig",
        operation="row_upsert",
        hlc_timestamp=101,
        value={"qty": 3},
        etag="etag-v1",
    )

    async def _run_second() -> Any:
        second_started.set()
        return await engine.sync_batch(ctx, [mut_b])

    task_a = asyncio.create_task(engine.sync_batch(ctx, [mut_a]))
    await entered.wait()
    task_b = asyncio.create_task(_run_second())
    await second_started.wait()
    release.set()
    res_a, res_b = await asyncio.gather(task_a, task_b)
    assert entered.is_set()
    assert len(writes) == 1
    applied_counts = sorted((len(res_a.applied_ids), len(res_b.applied_ids)))
    conflict_counts = sorted((len(res_a.conflict_ids), len(res_b.conflict_ids)))
    assert applied_counts == [0, 1]
    assert conflict_counts == [0, 1]


async def test_etag_contract_missing_blank_unknown_stale_and_same_batch_rotation() -> None:
    """Verify missing, blank, unknown, stale, and same-batch rotated ETag handling."""
    handled: list[str] = []

    async def row_handler(_ctx: ApexSessionContext, mutation: ApexOfflineMutation) -> bool:
        handled.append(mutation.mutation_id)
        return True

    engine = ApexOfflineSyncEngine(row_handler=row_handler)
    engine.register_etag("orders_ig:P12_STATUS", "etag-v1")
    engine.register_etag("orders_ig:row-del", "etag-del-1")
    engine.register_etag("orders_ig:dv-patch", "etag-dv-1")
    ctx = _make_context()

    mutations = [
        ApexOfflineMutation(
            mutation_id="missing-registered-etag",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=10,
            item_name="P12_STATUS",
            value="NO_TAG",
            etag=None,
        ),
        ApexOfflineMutation(
            mutation_id="blank-registered-etag",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=11,
            item_name="P12_STATUS",
            value="BLANK_TAG",
            etag="   ",
        ),
        ApexOfflineMutation(
            mutation_id="unknown-with-etag",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=12,
            item_name="P12_UNKNOWN",
            value="BAD",
            etag="etag-ghost",
        ),
        ApexOfflineMutation(
            mutation_id="unregistered-row-upsert",
            region_id="orders_ig",
            operation="row_upsert",
            hlc_timestamp=13,
            value={"id": 1},
        ),
        ApexOfflineMutation(
            mutation_id="ok-item-first",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=20,
            item_name="P12_STATUS",
            value="ACCEPTED",
            etag="etag-v1",
        ),
        ApexOfflineMutation(
            mutation_id="stale-in-same-batch",
            region_id="orders_ig",
            operation="set_item",
            hlc_timestamp=21,
            item_name="P12_STATUS",
            value="STALE_SECOND",
            etag="etag-v1",
        ),
        ApexOfflineMutation(
            mutation_id="row-del",
            region_id="orders_ig",
            operation="row_delete",
            hlc_timestamp=22,
            value={"id": 9},
            etag="etag-del-1",
        ),
        ApexOfflineMutation(
            mutation_id="dv-patch",
            region_id="orders_ig",
            operation="duality_patch",
            hlc_timestamp=23,
            value={"status": "CLOSED"},
            etag="etag-dv-1",
        ),
    ]

    result = await engine.sync_batch(ctx, mutations)
    assert result.applied_ids == ("ok-item-first", "row-del", "dv-patch")
    assert result.conflict_ids == (
        "missing-registered-etag",
        "blank-registered-etag",
        "unknown-with-etag",
        "unregistered-row-upsert",
        "stale-in-same-batch",
    )
    assert handled == ["row-del", "dv-patch"]
    assert result.updated_context.page_items["P12_STATUS"] == "ACCEPTED"


async def test_untracked_set_item_rejects_equal_timestamp_and_failed_persistence_allows_retry() -> None:
    """Untracked page items enforce strict HLC ordering and failed persistence rolls back staged state."""
    engine = ApexOfflineSyncEngine()
    watermark = engine.record_server_item_write("P12_STATUS", hlc_timestamp=500)
    ctx = _make_context()

    equal_res = await engine.sync_batch(
        ctx,
        [
            ApexOfflineMutation(
                mutation_id="mut-equal",
                region_id="orders_ig",
                operation="set_item",
                hlc_timestamp=watermark,
                item_name="P12_STATUS",
                value="REJECTED",
            )
        ],
    )
    assert equal_res.applied_ids == ()
    assert equal_res.conflict_ids == ("mut-equal",)

    pool = _FlakyOraclePool(fail_sync=True)
    live = _ItemLiveState(p12_status="DRAFT")
    mut = ApexOfflineMutation(
        mutation_id="mut-newer",
        region_id="orders_ig",
        operation="set_item",
        hlc_timestamp=watermark + 1,
        item_name="P12_STATUS",
        value="SUBMITTED",
    )

    with pytest.raises(RuntimeError, match="transient persist failure"):
        await engine.sync_batch(ctx, [mut], pool=pool, live_state=live)
    assert live.p12_status == "DRAFT"

    retried = await engine.sync_batch(ctx, [mut], pool=pool, live_state=live)
    assert retried.applied_ids == ("mut-newer",)
    assert retried.conflict_ids == ()
    assert live.p12_status == "SUBMITTED"


async def test_apex_offline_sync_engine_delta_overlay_preserves_concurrent_etag_without_full_copy() -> None:
    """10k-entry sync_batch uses O(batch) delta overlays and preserves concurrent register_etag writes."""
    row_entered = asyncio.Event()
    row_release = asyncio.Event()

    async def row_handler(_ctx: ApexSessionContext, _mut: ApexOfflineMutation) -> bool:
        row_entered.set()
        await row_release.wait()
        return True

    engine = ApexOfflineSyncEngine(row_handler=row_handler, max_tracked_entries=10_050)
    for idx in range(10_000):
        engine.register_etag(f"r:{idx}", f"e-{idx}")
        engine.record_server_item_write(f"P1_ITEM_{idx}", hlc_timestamp=idx + 1)

    engine.register_etag("orders_ig:row-1", "etag-v1")
    watermarks_ref = engine._item_watermarks
    etags_ref = engine._etags

    ctx = ApexSessionContext(app_id=100, page_id=1, session_id=1, app_user="ALICE")
    sync_task = asyncio.create_task(
        engine.sync_batch(
            ctx,
            [
                ApexOfflineMutation(
                    mutation_id="row-1",
                    region_id="orders_ig",
                    operation="row_upsert",
                    hlc_timestamp=20_000,
                    etag="etag-v1",
                ),
                ApexOfflineMutation(
                    mutation_id="item-1",
                    region_id="orders_ig",
                    operation="set_item",
                    hlc_timestamp=20_001,
                    item_name="P1_STATUS",
                    value="DONE",
                ),
            ],
        )
    )
    await asyncio.wait_for(row_entered.wait(), 2.0)
    engine.register_etag("concurrent:row-99", "etag-concurrent")
    row_release.set()

    result = await asyncio.wait_for(sync_task, 2.0)
    assert result.applied_ids == ("row-1", "item-1")
    assert engine._item_watermarks is watermarks_ref
    assert engine._etags is etags_ref
    assert engine._etags.get("concurrent:row-99") == "etag-concurrent"
    assert engine._etags.get("orders_ig:row-1") == "hlc:20000:row-1"
    assert engine._item_watermarks.get("P1_STATUS") == 20_001


async def test_apex_offline_sync_engine_preserves_same_key_concurrent_register_etag() -> None:
    """sync_batch does not overwrite a newer register_etag written for the same resource key during await."""
    row_entered = asyncio.Event()
    row_release = asyncio.Event()

    async def row_handler(_ctx: ApexSessionContext, _mut: ApexOfflineMutation) -> bool:
        row_entered.set()
        await row_release.wait()
        return True

    engine = ApexOfflineSyncEngine(row_handler=row_handler)
    engine.register_etag("orders_ig:row-1", "etag-v1")
    ctx = ApexSessionContext(app_id=100, page_id=1, session_id=1, app_user="ALICE")

    sync_task = asyncio.create_task(
        engine.sync_batch(
            ctx,
            [
                ApexOfflineMutation(
                    mutation_id="row-1",
                    region_id="orders_ig",
                    operation="row_upsert",
                    hlc_timestamp=30_000,
                    etag="etag-v1",
                ),
            ],
        )
    )
    await asyncio.wait_for(row_entered.wait(), 2.0)
    engine.register_etag("orders_ig:row-1", "etag-v2-concurrent")
    row_release.set()

    result = await asyncio.wait_for(sync_task, 2.0)
    assert result.applied_ids == ("row-1",)
    assert engine._etags.get("orders_ig:row-1") == "etag-v2-concurrent"
