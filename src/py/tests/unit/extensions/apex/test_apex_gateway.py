"""Unit tests for APEX gateway page bindings, policy limits, and mutation approval."""

import asyncio
import math
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import pytest

from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse
from vertebra.agent.a2a.models import AgentSkill
from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.extensions.apex import gateway as gateway_mod
from vertebra.extensions.apex.gateway import (
    ApexAccessPolicy,
    ApexGateway,
    ApexPageToolSpec,
    ApexPolicyEvaluator,
)
from vertebra.extensions.apex.session import ApexSessionContext


class _RecordingOracleConn:
    __slots__ = ("action", "client_identifier", "ecid", "econtext_id", "executed", "module")

    def __init__(self) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.client_identifier: str | None = None
        self.ecid: str | None = None
        self.econtext_id: str | None = None
        self.executed: list[tuple[str, Any]] = []

    async def execute(self, statement: str, parameters: dict[str, Any] | list[Any] | None = None) -> None:
        self.executed.append((statement, parameters))


class _RecordingOraclePool:
    __slots__ = ("acquire_count", "conn")

    def __init__(self) -> None:
        self.conn = _RecordingOracleConn()
        self.acquire_count = 0

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator[_RecordingOracleConn]:
        self.acquire_count += 1
        yield self.conn


def _make_page_tool(*, is_mutating: bool = True) -> ApexPageToolSpec:
    return ApexPageToolSpec(
        app_id=105,
        page_id=12,
        process_name="APPROVE_ORDER",
        package_procedure="APEX_ORDER_PKG.APPROVE",
        description="Approve an order",
        is_mutating=is_mutating,
        page_items=("P12_ORDER_ID",),
    )


def _make_policy(*, app_id: int = 105, max_mutation_amount: float = 500.0) -> ApexAccessPolicy:
    return ApexAccessPolicy(
        principal_email="buyer@example.com",
        app_id=app_id,
        workspace_id=1001,
        authorization_schemes=("IS_APPROVER",),
        max_mutation_amount=max_mutation_amount,
        allowed_targets=("APEX_ORDER_PKG", "ORDS_ORDERS"),
    )


def _make_context(*, app_id: int = 105, page_id: int = 12) -> ApexSessionContext:
    return ApexSessionContext(
        app_id=app_id,
        page_id=page_id,
        session_id=42,
        app_user="BUYER",
    )


def test_register_page_tool_rejects_partial_or_mismatched_bindings_atomically() -> None:
    """Partial bindings, dry_run with bindings, and app/page mismatches leave both registries empty."""
    pool = _RecordingOraclePool()
    policy = _make_policy()
    ctx = _make_context()
    spec = _make_page_tool()

    invalid_kwargs: list[dict[str, Any]] = [
        {},
        {"policy": policy},
        {"pool": pool},
        {"context": ctx},
        {"policy": policy, "pool": pool},
        {"policy": policy, "context": ctx},
        {"pool": pool, "context": ctx},
        {"dry_run": True, "policy": policy},
        {"dry_run": True, "policy": policy, "pool": pool, "context": ctx},
        {"policy": _make_policy(app_id=999), "pool": pool, "context": ctx},
        {"policy": policy, "pool": pool, "context": _make_context(app_id=999)},
        {"policy": policy, "pool": pool, "context": _make_context(page_id=99)},
    ]

    for kwargs in invalid_kwargs:
        gateway = ApexGateway("apex-agent", "https://agents.example.com/a2a")
        with pytest.raises(ValueError):
            gateway.register_page_tool(spec, **kwargs)
        assert gateway.build_mcp_tools() == {}
        assert gateway.build_agent_card().skills == ()


async def test_register_page_tool_dry_run_and_bound_execution() -> None:
    """Dry runs return only status=dry_run with no I/O; bound page tools execute and strip confirmation_token."""
    pool = _RecordingOraclePool()
    policy = _make_policy()
    ctx = _make_context()
    gate = AsyncConfirmationGate()
    gateway = ApexGateway("apex-agent", "https://agents.example.com/a2a", confirmation_gate=gate)

    dry_spec = ApexPageToolSpec(
        app_id=105,
        page_id=10,
        process_name="PREVIEW_ORDER",
        package_procedure="APEX_ORDER_PKG.PREVIEW",
        is_mutating=False,
        page_items=("P10_ID",),
    )
    dry_tool = gateway.register_page_tool(dry_spec, dry_run=True)
    assert dry_tool.requires_confirmation is False
    assert "confirmation_token" not in dry_tool.input_schema["properties"]
    assert await dry_tool.invoke({"P10_ID": "99"}) == {"status": "dry_run"}
    assert pool.acquire_count == 0

    bound_spec = _make_page_tool(is_mutating=True)
    bound_tool = gateway.register_page_tool(
        bound_spec,
        policy=policy,
        pool=pool,
        context=ctx,
        amount=100.0,
        required_scheme="IS_APPROVER",
    )
    assert bound_tool.requires_confirmation is True
    assert bound_tool.input_schema["properties"]["confirmation_token"] == {"type": "string"}
    assert "confirmation_token" not in bound_tool.input_schema["required"]

    pending = await bound_tool.invoke({"P12_ORDER_ID": "45001"})
    assert pending["status"] == "confirmation_required"
    assert pool.acquire_count == 0

    await gate.approve("tok-1", target="APEX_ORDER_PKG.APPROVE", payload={"P12_ORDER_ID": "45001"})
    executed = await bound_tool.invoke({"P12_ORDER_ID": "45001", "confirmation_token": "tok-1"})
    assert executed["status"] == "executed"
    assert pool.acquire_count == 1
    plsql_sql, plsql_binds = pool.conn.executed[1]
    assert "APEX_ORDER_PKG.APPROVE" in plsql_sql
    assert plsql_binds == {"P12_ORDER_ID": "45001"}
    assert "confirmation_token" not in plsql_binds


def test_register_skill_adapter_validation_and_plsql_ords_skill_publication() -> None:
    """register_skill preserves requires_confirmation, rejects missing callable fn, and publishes skills."""
    gateway = ApexGateway("apex-agent", "https://agents.example.com/a2a")
    skill = AgentSkill(id="custom_tool", name="custom_tool", description="Custom", tags=("apex",))

    with pytest.raises(ValueError, match="callable fn"):
        gateway.register_skill(skill, SimpleNamespace(name="custom_tool", description="No fn"))
    assert gateway.build_mcp_tools() == {}
    assert gateway.build_agent_card().skills == ()

    with pytest.raises(ValueError, match="callable fn"):
        gateway.register_skill(skill, SimpleNamespace(name="custom_tool", fn="not-callable"))
    assert gateway.build_mcp_tools() == {}
    assert gateway.build_agent_card().skills == ()

    adapted = SimpleNamespace(
        name="custom_tool",
        description="Adapted tool",
        fn=lambda: {"ok": True},
        input_schema={"type": "object", "properties": {}},
        requires_confirmation=True,
    )
    gateway.register_skill(skill, adapted)
    tools = gateway.build_mcp_tools()
    assert tools["custom_tool"].requires_confirmation is True

    pool = _RecordingOraclePool()
    policy = _make_policy()
    ctx = _make_context()
    caller_schema = {"type": "object", "properties": {"p_id": {"type": "integer"}}, "required": ["p_id"]}

    plsql_tool = gateway.register_plsql_tool(
        "APEX_ORDER_PKG.APPROVE",
        "Approve order via PL/SQL",
        caller_schema,
        policy,
        pool,
        ctx,
        is_mutating=True,
    )
    assert plsql_tool.requires_confirmation is True
    assert plsql_tool.input_schema["properties"]["confirmation_token"] == {"type": "string"}
    assert "confirmation_token" not in plsql_tool.input_schema["required"]
    assert "confirmation_token" not in caller_schema["properties"]

    ords_tool = gateway.register_ords_tool(
        "ORDS_ORDERS",
        "Submit order via ORDS",
        caller_schema,
        policy,
        is_mutating=True,
    )
    assert ords_tool.requires_confirmation is True
    assert ords_tool.input_schema["properties"]["confirmation_token"] == {"type": "string"}
    assert "confirmation_token" not in ords_tool.input_schema["required"]

    skills_by_id = {s.id: s for s in gateway.build_agent_card().skills}
    assert skills_by_id["apex_order_pkg_approve"].name == "apex_order_pkg_approve"
    assert skills_by_id["apex_order_pkg_approve"].description == "Approve order via PL/SQL"
    assert "apex" in skills_by_id["apex_order_pkg_approve"].tags
    assert skills_by_id["ords_orders"].name == "ords_orders"
    assert skills_by_id["ords_orders"].description == "Submit order via ORDS"
    assert "apex" in skills_by_id["ords_orders"].tags


@pytest.mark.parametrize("bad_value", [-1.0, -0.001, math.nan, math.inf, -math.inf, True, False])
def test_policy_and_evaluator_reject_invalid_numeric_configuration(bad_value: Any) -> None:
    """Invalid max_mutation_amount and confirmation_threshold values raise ValueError."""
    with pytest.raises(ValueError, match="max_mutation_amount"):
        ApexAccessPolicy(
            principal_email="buyer@example.com",
            app_id=105,
            max_mutation_amount=bad_value,
            allowed_targets=("APEX_ORDER_PKG",),
        )
    with pytest.raises(ValueError, match="confirmation_threshold"):
        ApexPolicyEvaluator(confirmation_threshold=bad_value)


@pytest.mark.parametrize("bad_amount", [-1.0, math.nan, math.inf, -math.inf, True, False])
async def test_policy_evaluator_denies_invalid_amounts_without_io(bad_amount: Any) -> None:
    """Invalid runtime amounts are denied via ApexPolicyDecision and never touch pool or HTTP."""
    pool = _RecordingOraclePool()
    stub = StubRequester(lambda *_args: HttpResponse(200, [], b"{}"))
    gateway = ApexGateway(
        "apex-agent",
        "https://agents.example.com/a2a",
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
    )
    policy = _make_policy(max_mutation_amount=1000.0)
    ctx = _make_context()

    decision = gateway.policy_evaluator.evaluate(policy, "APEX_ORDER_PKG", amount=bad_amount)
    assert decision.allowed is False
    assert decision.requires_confirmation is False

    with pytest.raises(PermissionError, match="Invalid amount"):
        await gateway.execute_plsql_process(pool, policy, ctx, "APEX_ORDER_PKG.APPROVE", {}, amount=bad_amount)
    with pytest.raises(PermissionError, match="Invalid amount"):
        await gateway.execute_ords_rest(policy, "ORDS_ORDERS", {"id": 1}, amount=bad_amount)

    assert pool.acquire_count == 0
    assert stub.calls == []


async def test_zero_ceiling_exact_ceiling_and_threshold_confirmation() -> None:
    """Zero is a real ceiling, exact ceiling is allowed, and threshold-triggered calls enforce single-use approval."""
    evaluator = ApexPolicyEvaluator(confirmation_threshold=100.0)
    zero_policy = _make_policy(max_mutation_amount=0.0)
    assert evaluator.evaluate(zero_policy, "APEX_ORDER_PKG", amount=0.0).allowed is True
    assert evaluator.evaluate(zero_policy, "APEX_ORDER_PKG", amount=0.01).allowed is False

    capped_policy = _make_policy(max_mutation_amount=250.0)
    exact = evaluator.evaluate(capped_policy, "APEX_ORDER_PKG", amount=250.0, required_scheme="IS_APPROVER")
    assert exact.allowed is True
    assert exact.requires_confirmation is True
    assert evaluator.evaluate(capped_policy, "APEX_ORDER_PKG", amount=250.01).allowed is False

    stub = StubRequester(lambda *_args: HttpResponse(200, [], b'{"ok":true}'))
    gate = AsyncConfirmationGate()
    gateway = ApexGateway(
        "apex-agent",
        "https://agents.example.com/a2a",
        policy_evaluator=evaluator,
        confirmation_gate=gate,
        ords_base_url="https://ords.example.com/ords/hr",
        http_client=stub,
    )

    with pytest.raises(PermissionError, match="exceeds max_mutation_amount"):
        await gateway.execute_ords_rest(zero_policy, "ORDS_ORDERS", {"id": 1}, amount=1.0)
    assert stub.calls == []

    pending = await gateway.execute_ords_rest(capped_policy, "ORDS_ORDERS", {"id": 1}, amount=100.0)
    assert pending["status"] == "confirmation_required"
    assert stub.calls == []

    await gate.approve("tok-threshold", target="ORDS_ORDERS", payload={"id": 1})
    ok = await gateway.execute_ords_rest(
        capped_policy,
        "ORDS_ORDERS",
        {"id": 1},
        amount=100.0,
        confirmation_token="tok-threshold",
    )
    assert ok == {"ok": True}
    assert len(stub.calls) == 1

    reused = await gateway.execute_ords_rest(
        capped_policy,
        "ORDS_ORDERS",
        {"id": 1},
        amount=100.0,
        confirmation_token="tok-threshold",
    )
    assert reused["status"] == "confirmation_required"
    assert len(stub.calls) == 1


async def test_default_ords_transport_error_is_sanitized() -> None:
    """Default ORDS failure raises RuntimeError with operation and status only, excluding private markers."""
    secret_marker = "PRIVATE_DB_LEAK_TOKEN_999"
    stub = StubRequester(lambda *_args: HttpResponse(502, [("x-secret", secret_marker)], secret_marker.encode()))
    gateway = ApexGateway(
        "apex-agent",
        "https://agents.example.com/a2a",
        ords_base_url="https://internal.secret.example.com/ords/hr",
        http_client=stub,
    )
    policy = _make_policy()

    with pytest.raises(RuntimeError) as exc_info:
        await gateway.execute_ords_rest(
            policy,
            "ORDS_ORDERS",
            {"id": 1},
            bearer_token="bearer-secret-xyz",
        )
    message = str(exc_info.value)
    assert "POST" in message
    assert "502" in message
    assert secret_marker not in message
    assert "internal.secret.example.com" not in message
    assert "bearer-secret-xyz" not in message


async def test_gateway_concurrent_requests_initialize_single_async_http_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent ApexGateway ORDS requests before first init construct exactly one AsyncHttpClient."""
    created_clients: list[Any] = []
    barrier = asyncio.Barrier(8)

    class _FakeResp:
        status = 200
        content = b'{"ok": true}'

    class _FakeAsyncHttpClient:
        def __init__(self, *, follow_redirects: bool = False) -> None:
            assert follow_redirects is False
            self.closed = False
            created_clients.append(self)

        async def request(self, *_args: Any, **_kwargs: Any) -> _FakeResp:
            await asyncio.wait_for(barrier.wait(), timeout=5.0)
            return _FakeResp()

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(gateway_mod, "AsyncHttpClient", _FakeAsyncHttpClient)
    gw = ApexGateway("gw", "https://agent.example/a2a", ords_base_url="https://ords.example/hr")
    policy = ApexAccessPolicy(principal_email="u@example.com", app_id=100, allowed_targets=("orders",))

    try:
        results = await asyncio.wait_for(
            asyncio.gather(*(gw.execute_ords_rest(policy, "orders", {"i": idx}) for idx in range(8))),
            timeout=5.0,
        )
        assert len(results) == 8
        assert len(created_clients) == 1
        assert not created_clients[0].closed
    finally:
        await gw.aclose()
    assert created_clients[0].closed
