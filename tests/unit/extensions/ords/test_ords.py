"""Unit tests for Oracle ORDS + APEX islands, offline sync, federation, confirmation gates, and WireServer."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import vertebra.extensions.ords as ords_mod
from tests.unit._wire import StubRequester, WireRequest, WireResponse, WireServer
from vertebra._vertebra import AsyncHttpClient, HttpResponse
from vertebra.agent.confirmation import AsyncConfirmationGate as RuntimeAsyncConfirmationGate
from vertebra.agent.confirmation import SyncConfirmationGate as RuntimeSyncConfirmationGate
from vertebra.extensions.ords import (
    ApexAccessPolicy,
    ApexFederatedQuery,
    ApexFederatedSource,
    ApexGateway,
    ApexIslandRegistry,
    ApexIslandSpec,
    ApexOfflineMutation,
    ApexOfflineSyncEngine,
    ApexPageToolSpec,
    ApexSessionContext,
    AsyncConfirmationGate,
    DualityViewMCPHandler,
    DualityViewSpec,
    ORDSError,
    ORDSMCPSynthesizer,
    ORDSOpenAPIGenerator,
    ORDSRestTransport,
    SyncConfirmationGate,
)
from vertebra.extensions.ords.apex import gateway as apex_gateway_mod
from vertebra.extensions.ords.apex.gateway import AsyncConfirmationGate as GatewayAsyncConfirmationGate
from vertebra.extensions.ords.apex.gateway import SyncConfirmationGate as GatewaySyncConfirmationGate
from vertebra.framework.realtime.live import LiveState
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.serializers import decode_json, encode_json_bytes


class FakeOracleConn:
    """In-memory mock of an async Oracle connection."""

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
    """In-memory mock of an async Oracle connection pool."""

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
    assert "APEX_SESSION.ATTACH" in pool.conn.executed[0][0]
    assert "APEX_UTIL.SET_SESSION_STATE(:item_k_0, :item_v_0);" in pool.conn.executed[1][0]
    assert "APEX_SESSION.DETACH;" in pool.conn.executed[2][0]


def test_apex_federated_query_plan_with_session_bindings(tmp_path: Path) -> None:
    """Verify ApexFederatedQuery registers multi-engine sources, builds real plans, and injects APEX session bindings."""
    orders_schema = pa.schema([pa.field("id", pa.int64()), pa.field("order_id", pa.int64())])

    class _StubOracleDriver:
        dialect = "oracle"

        def stream_arrow_batches(self, sql: str, parameters: Any = None, *, batch_size: int = 8192) -> Any:
            _ = (sql, parameters, batch_size)
            yield pa.RecordBatch.from_pylist([{"id": 1, "order_id": 1001}], schema=orders_schema)

    shipments_path = tmp_path / "shipments.parquet"
    pq.write_table(pa.Table.from_pylist([{"order_id": 1, "tracking_no": "TRK-001"}]), shipments_path)

    federated = ApexFederatedQuery()
    federated.register_source(
        ApexFederatedSource(alias="APEX_ORDERS", uri="oracle://orders_dv", format="oracle", source_table="ORDERS_DV"),
        driver=_StubOracleDriver(),
        schema=orders_schema,
    )
    federated.register_source(
        ApexFederatedSource(
            alias="ARCHIVE_SHIPMENTS",
            uri=shipments_path.as_uri(),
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
        "SELECT o.order_id, s.tracking_no, :APP_USER AS active_user, :P12_WAREHOUSE_ID AS wh "
        "FROM APEX_ORDERS o JOIN ARCHIVE_SHIPMENTS s ON o.id = s.order_id",
    )
    assert plan["logical_plan"]
    assert plan["physical_plan"]
    assert plan["referenced_tables"] == ["APEX_ORDERS", "ARCHIVE_SHIPMENTS"]
    assert plan["session_binds"] == {"APP_USER": "CODY.FINCHER", "P12_WAREHOUSE_ID": "WH_WEST"}


def test_apex_confirmation_gate_unification_and_clean_break_exports() -> None:
    """Verify runtime confirmation gate unification and canonical ORDS exports with zero legacy aliases."""
    assert AsyncConfirmationGate is RuntimeAsyncConfirmationGate
    assert GatewayAsyncConfirmationGate is RuntimeAsyncConfirmationGate
    assert SyncConfirmationGate is RuntimeSyncConfirmationGate
    assert GatewaySyncConfirmationGate is RuntimeSyncConfirmationGate
    assert ORDSRestTransport is apex_gateway_mod.ORDSRestTransport
    assert "ORDSRestTransport" in ords_mod.__all__
    assert not hasattr(ords_mod, "OrdsRestTransport")
    assert not hasattr(ords_mod, "ApexOpenAPIGenerator")

    gate = SyncConfirmationGate()
    assert gate.approve("tok-wild", target="*") is True
    assert gate.consume("tok-wild", target="ANY_PKG.PROC", payload={"x": 1}) is True
    assert gate.consume("tok-wild", target="ANY_PKG.PROC", payload={"x": 1}) is False


async def test_ords_owned_async_http_client_lifecycle_with_wire_server(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify default owned AsyncHttpClient executes live HTTP calls and closes cleanly on aclose."""
    for env_var in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(env_var, raising=False)

    def handle(req: WireRequest) -> WireResponse:
        if req.method == "POST" and req.target == "/ords/hr/orders":
            return WireResponse(200, chunks=(encode_json_bytes({"ok": True, "body": decode_json(req.body)}),))
        if req.method == "GET" and req.target == "/ords/hr/ORDER_DV/7":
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

        gen = ORDSOpenAPIGenerator(f"{server.url}/ords/hr")
        gen.load_ords_openapi(
            "hr",
            {"paths": {"/employees/{id}": {"get": {"operationId": "get_employee"}}}},
        )
        synth = ORDSMCPSynthesizer(gen)
        emp_tool = synth.build_tools()[0]
        assert await emp_tool.invoke({"id": 5}) == {"id": 5}
        await synth.aclose()


async def test_apex_gateway_policy_errors_and_custom_transport() -> None:
    """Verify ApexGateway policy denials, PL/SQL validation, UnsupportedBackendError, and custom transport."""
    pool = FakeOraclePool()
    gateway = ApexGateway(agent_name="apex-order-agent", endpoint_url="https://agents.example.com/a2a")
    gateway.register_page_tool(
        ApexPageToolSpec(
            app_id=105,
            page_id=12,
            process_name="APPROVE_ORDER",
            package_procedure="APEX_ORDER_PKG.APPROVE",
            is_mutating=True,
            page_items=("P12_ORDER_ID",),
        ),
        dry_run=True,
    )
    policy = ApexAccessPolicy(
        principal_email="buyer@example.com",
        app_id=105,
        authorization_schemes=("IS_ORDER_APPROVER",),
        max_mutation_amount=50000.0,
        allowed_targets=("APEX_ORDER_PKG", "ORDS_ORDERS"),
    )
    ctx = _make_context()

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

    stub = StubRequester(lambda *_args: HttpResponse(500, [], b"error"))
    custom_calls: list[tuple[str, dict[str, Any], dict[str, str]]] = []

    async def custom_transport(alias: str, payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        custom_calls.append((alias, payload, headers))
        return {"custom": True, "alias": alias}

    custom_gw = ApexGateway(
        "gw",
        "https://agents.example.com/a2a",
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
        ords_transport=custom_transport,
    )
    assert await custom_gw.execute_ords_rest(policy, "ORDS_ORDERS", {"id": 7}) == {
        "custom": True,
        "alias": "ORDS_ORDERS",
    }
    assert len(custom_calls) == 1
    assert stub.calls == []

    err_gw = ApexGateway(
        "gw",
        "https://agents.example.com/a2a",
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
    )
    with pytest.raises(ORDSError, match="HTTP 500"):
        await err_gw.execute_ords_rest(policy, "ORDS_ORDERS", {"id": 7})


async def test_offline_sync_engine_retry_concurrent_etag_and_same_key_preservation() -> None:
    """Verify failed persistence leaves state clean for retry and concurrent register_etag is preserved."""

    class _FlakyConn(FakeOracleConn):
        def __init__(self) -> None:
            super().__init__()
            self.fail_sync = True

        async def execute(self, statement: str, parameters: dict[str, Any] | list[Any] | None = None) -> None:
            if self.fail_sync and "APEX_UTIL.SET_SESSION_STATE" in statement:
                self.fail_sync = False
                raise RuntimeError("transient persist failure")
            await super().execute(statement, parameters)

    class _FlakyPool(FakeOraclePool):
        def __init__(self) -> None:
            self.conn = _FlakyConn()

    engine = ApexOfflineSyncEngine()
    watermark = engine.record_server_item_write("P12_STATUS", hlc_timestamp=500)
    ctx = _make_context()
    pool = _FlakyPool()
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
    assert live.p12_status == "SUBMITTED"

    row_entered = asyncio.Event()
    row_release = asyncio.Event()

    async def row_handler(_ctx: ApexSessionContext, _mut: ApexOfflineMutation) -> bool:
        row_entered.set()
        await row_release.wait()
        return True

    concurrent_engine = ApexOfflineSyncEngine(row_handler=row_handler)
    concurrent_engine.register_etag("orders_ig:row-1", "etag-v1")
    sync_task = asyncio.create_task(
        concurrent_engine.sync_batch(
            ctx,
            [
                ApexOfflineMutation(
                    mutation_id="row-1",
                    region_id="orders_ig",
                    operation="row_upsert",
                    hlc_timestamp=30_000,
                    etag="etag-v1",
                )
            ],
        )
    )
    await asyncio.wait_for(row_entered.wait(), 2.0)
    concurrent_engine.register_etag("orders_ig:row-1", "etag-v2-concurrent")
    row_release.set()

    result = await asyncio.wait_for(sync_task, 2.0)
    assert result.applied_ids == ("row-1",)
    assert await concurrent_engine.store.get_etag("default", "orders_ig:row-1") == "etag-v2-concurrent"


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


async def test_apex_offline_sync_engine_etag_bump_lru_and_row_handler_required() -> None:
    """Verify applied mutations bump ETags, enforce LRU bounds, and conflict when row_handler is None."""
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
    assert await engine.store.get_etag("default", "r:k1") is None
    assert await engine.store.get_etag("default", "r:k2") == "e2"
    assert await engine.store.get_etag("default", "r:k3") == "e3"

    engine.record_server_item_write("P12_A", hlc_timestamp=10)
    engine.record_server_item_write("P12_B", hlc_timestamp=20)
    engine.record_server_item_write("P12_C", hlc_timestamp=30)
    assert await engine.store.get_watermark("default", "P12_A") is None
    assert await engine.store.get_watermark("default", "P12_B") is not None
    assert await engine.store.get_watermark("default", "P12_C") is not None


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


def test_ords_package_lazy_exports_contract() -> None:
    """Verify vertebra.extensions.ords and vertebra.extensions.ords.apex expose PEP 562 lazy exports."""
    import vertebra.extensions.ords.apex as apex_pkg

    assert set(ords_mod.__all__).issubset(set(dir(ords_mod)))
    assert set(apex_pkg.__all__).issubset(set(dir(apex_pkg)))
    assert ords_mod.ORDSOpenAPIGenerator is ORDSOpenAPIGenerator
    assert apex_pkg.ApexGateway is ApexGateway
    missing_name = "NonExistentORDSSymbol"
    with pytest.raises(AttributeError):
        _ = getattr(ords_mod, missing_name)
