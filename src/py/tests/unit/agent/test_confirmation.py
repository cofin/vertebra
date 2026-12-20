"""Unit tests for ConfirmationGate, approval binding, and provider confirmation tools."""

import asyncio
import dataclasses
import inspect
import sys
import threading
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import Any

import msgspec
import pytest

from tests._support.http import DummyMockModel
from vertebra.agent import (
    Agent,
    AgentContext,
    AgentRuntime,
    AsyncConfirmationGate,
    CallerIdentity,
    ModelDelta,
    PermissionDeniedError,
    SyncConfirmationGate,
    Tool,
    ToolArgumentError,
    TurnRequest,
    build_tools,
)
from vertebra.agent.confirmation import (
    CacheConfirmationStore,
    ConfirmationCapacityError,
    ConfirmationTicket,
    ConfirmationTicketStore,
)
from vertebra.agent.core import tool
from vertebra.agent.core.jsonrpc import JSONRPCException
from vertebra.agent.mcp import MCPCore
from vertebra.agent.mcp._core.base import CONFIRMATION_REQUIRED, CONFIRMATION_TOKEN_META_KEY
from vertebra.cache import SyncCacheStore
from vertebra.db.driver import DatabaseError
from vertebra.typing import ToolPolicyError, VertebraError
from vertebra.utils.concurrency import TaskGroup, run_sync


async def test_confirmation_gate_pause_and_approval() -> None:
    """Verify tools requiring confirmation pause the turn until approved."""
    gate = AsyncConfirmationGate()
    executed_dangerous_tool: list[str] = []

    async def drop_database() -> str:
        executed_dangerous_tool.append("dropped")
        return "Database deleted"

    danger_tool = Tool(
        name="drop_db",
        description="Drop production database",
        fn=drop_database,
        requires_confirmation=True,
    )

    agent = Agent(name="AdminAgent", tools=(danger_tool,))
    deltas = [
        ModelDelta(
            event_type="tool_call",
            tool_name="drop_db",
            call_id="call_drop",
            arguments={},
        )
    ]

    mock_model = DummyMockModel([deltas])
    runtime = AgentRuntime(model_provider=mock_model, default_agent=agent, confirmation_gate=gate)

    req1 = TurnRequest(session_id="sess_gate", message="Please drop the database")
    resp1 = await runtime.run_turn(req1)

    assert resp1.confirmation_token is not None
    assert executed_dangerous_tool == []
    assert resp1.status == "confirmation_required"

    token = resp1.confirmation_token
    approved = await gate.approve(token)
    assert approved is True

    step_after_confirm = [
        ModelDelta(
            event_type="tool_call",
            tool_name="drop_db",
            call_id="call_drop",
            arguments={},
        ),
        ModelDelta(event_type="delta", text="Database successfully dropped."),
    ]
    mock_model.responses = [step_after_confirm[0], step_after_confirm[1]]
    mock_model.call_count = 0

    req2 = TurnRequest(session_id="sess_gate", message="Proceed with drop", confirmation_token=token)
    resp2 = await runtime.run_turn(req2)
    assert executed_dangerous_tool == ["dropped"]
    assert "dropped" in resp2.response.lower()


class _ConfirmedToolProvider:
    """Neutral provider exposing confirmation and exact failure propagation."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.failure: BaseException | None = None

    def operations(self) -> dict[str, Any]:
        return {"query": self.query}

    def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> str | None:
        return "Approval required" if arguments["sql"] != "SELECT 1" else None

    async def query(self, sql: str, params: dict[str, Any] | None = None, limit: int = 10) -> dict[str, Any]:
        if self.failure is not None:
            raise self.failure
        result = {"sql": sql, "params": params, "limit": limit}
        self.calls.append(result)
        return result


async def test_provider_confirmation_binds_arguments_defaults_and_trusted_owner() -> None:
    """Approval binds deep-copied canonical arguments and injected caller identity."""
    provider = _ConfirmedToolProvider()
    gate = AsyncConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    owner = AgentContext(CallerIdentity(user_id="alice"))
    other = AgentContext(CallerIdentity(user_id="bob"))
    assert (await tool.invoke({"sql": "SELECT 1"}))["limit"] == 10
    params = {"ids": [1]}
    with pytest.raises(ToolArgumentError):
        await tool.invoke({"sql": "UPDATE t", "params": params, "context": other}, context=owner)
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": params}, context=owner)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    ticket = await gate.get_ticket(token)
    assert ticket is not None
    assert ticket.arguments == {"sql": "UPDATE t", "params": {"ids": [1]}, "limit": 10}
    assert ticket.owner_id == "default:alice"
    assert ticket.call_id == "call-query"
    params["ids"].append(2)
    assert ticket.arguments["params"] == {"ids": [1]}
    assert await gate.approve(token) is False
    assert await gate.approve(token, owner_id="default:alice") is True

    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": params, "confirmation_token": token},
            context=owner,
        )
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE other", "params": {"ids": [1]}, "confirmation_token": token},
            context=owner,
        )
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"ids": [1]}, "confirmation_token": token},
            context=other,
        )
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"ids": [1]}, "confirmation_token": token},
            context=None,
        )
    assert len(provider.calls) == 1

    result = await tool.invoke(
        {"sql": "UPDATE t", "params": {"ids": [1]}, "limit": 10, "confirmation_token": token},
        context=owner,
    )
    assert result == ticket.arguments
    assert len(provider.calls) == 2

    consumed_ticket = await gate.get_ticket(token)
    assert consumed_ticket is not None
    assert consumed_ticket.status == "consumed"

    with pytest.raises(PermissionDeniedError) as replay_exc:
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"ids": [1]}, "limit": 10, "confirmation_token": token},
            context=owner,
        )
    replay_token = str(replay_exc.value).split("ticket=", 1)[1].rstrip(")")
    assert replay_token != token
    assert len(provider.calls) == 2


@pytest.mark.parametrize("token_kind", ["missing", "unknown", "pending", "rejected", "wrong-tool", "wrong-arguments"])
async def test_provider_confirmation_denies_invalid_tickets(token_kind: str) -> None:
    """Only actual approved tickets for the same operation and arguments execute."""
    provider = _ConfirmedToolProvider()
    gate = AsyncConfirmationGate()
    token: str | None = None
    if token_kind == "unknown":
        token = "unknown-token"
    elif token_kind != "missing":
        ticket = await gate.request_confirmation(
            "other" if token_kind == "wrong-tool" else "query",
            "call-query",
            {"sql": "UPDATE other" if token_kind == "wrong-arguments" else "UPDATE t", "params": None, "limit": 10},
        )
        token = ticket.token
        if token_kind == "rejected":
            await gate.reject(token)
        elif token_kind != "pending":
            await gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await build_tools(provider, confirmation_gate=gate)["query"].invoke(
            {"sql": "UPDATE t", "confirmation_token": token}
        )
    assert provider.calls == []


@pytest.mark.parametrize(
    "failure_factory",
    [
        lambda: DatabaseError("native"),
        lambda: PermissionError("native permission"),
        lambda: RuntimeError("driver"),
        asyncio.CancelledError,
    ],
    ids=["database-error", "permission-error", "runtime-error", "cancelled-error"],
)
async def test_provider_tools_preserve_native_failures(failure_factory: Any) -> None:
    """Native driver and cancellation failures retain exact exception identity."""
    provider = _ConfirmedToolProvider()
    tool = build_tools(provider)["query"]
    failure = failure_factory()
    provider.failure = failure
    with pytest.raises(type(failure)) as exc:
        await tool.invoke({"sql": "SELECT 1"})
    assert exc.value is failure


async def test_provider_tools_translate_explicit_policy_errors() -> None:
    """Explicit ToolPolicyError refusals translate to PermissionDeniedError."""
    provider = _ConfirmedToolProvider()
    tool = build_tools(provider)["query"]
    provider.failure = ToolPolicyError("policy limit")
    with pytest.raises(PermissionDeniedError, match="policy limit"):
        await tool.invoke({"sql": "SELECT 1"})


async def test_provider_execution_uses_isolated_approved_arguments() -> None:
    """Caller mutations after authorization cannot change parameters awaiting execution."""
    entered = asyncio.Event()
    resume = asyncio.Event()

    class PausedProvider(_ConfirmedToolProvider):
        async def query(self, sql: str, params: dict[str, Any] | None = None, limit: int = 10) -> dict[str, Any]:
            entered.set()
            await resume.wait()
            return {"sql": sql, "params": params, "limit": limit}

    gate = AsyncConfirmationGate()
    tool = build_tools(PausedProvider(), confirmation_gate=gate)["query"]
    params = {"ids": [1]}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": params})
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(token)
    task = asyncio.create_task(tool.invoke({"sql": "UPDATE t", "params": params, "confirmation_token": token}))
    try:
        async with asyncio.timeout(5):
            await entered.wait()
            params["ids"].append(2)
            resume.set()
            assert (await task)["params"] == {"ids": [1]}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    ticket = await gate.get_ticket(token)
    assert ticket is not None
    assert ticket.arguments["params"] == {"ids": [1]}


@pytest.mark.parametrize(("approved", "replacement"), [(1, True), (True, 1), (1, 1.0), (1.0, 1)])
async def test_provider_confirmation_distinguishes_nested_scalar_types(approved: Any, replacement: Any) -> None:
    """Equal Python scalars with different native bind types require separate approval."""
    provider = _ConfirmedToolProvider()
    gate = AsyncConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    original = {"sql": "UPDATE t", "params": {"group": [{"value": approved}], "other": 2}}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke(original)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"other": 2, "group": [{"value": replacement}]}, "confirmation_token": token}
        )
    assert provider.calls == []
    equivalent = await tool.invoke(
        {
            "sql": "UPDATE t",
            "params": {"other": 2, "group": [{"value": approved}]},
            "limit": 10,
            "confirmation_token": token,
        }
    )
    assert type(equivalent["params"]["group"][0]["value"]) is type(approved)
    assert len(provider.calls) == 1


class _ApprovalStruct(msgspec.Struct, frozen=True, gc=False):
    values: dict[str, Any]


@dataclasses.dataclass(frozen=True)
class _ApprovalDataclass:
    values: dict[str, Any]


class _RecordConfirmedProvider(_ConfirmedToolProvider):
    """Provider accepting records converted by the public tool pipeline."""

    def __init__(self, record_type: str) -> None:
        super().__init__()
        self.record_type = record_type

    def operations(self) -> dict[str, Any]:
        return {"query": self.struct_query if self.record_type == "struct" else self.dataclass_query}

    async def struct_query(self, sql: str, record: _ApprovalStruct) -> Any:
        self.calls.append({"sql": sql, "record": record})
        return record

    async def dataclass_query(self, sql: str, record: _ApprovalDataclass) -> Any:
        self.calls.append({"sql": sql, "record": record})
        return record


@pytest.mark.parametrize("record_type", ["struct", "dataclass"])
@pytest.mark.parametrize(("approved", "replacement"), [(1, True), (1, 1.0)])
async def test_provider_confirmation_compares_converted_record_fields(
    record_type: str, approved: Any, replacement: Any
) -> None:
    """Converted records retain recursive field types when binding approval."""
    provider = _RecordConfirmedProvider(record_type)
    gate = AsyncConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    original = {"sql": "UPDATE t", "record": {"values": {"items": [{"value": approved}], "other": 2}}}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke(original)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {
                "sql": "UPDATE t",
                "record": {"values": {"other": 2, "items": [{"value": replacement}]}},
                "confirmation_token": token,
            }
        )
    assert provider.calls == []
    result = await tool.invoke({**original, "confirmation_token": token})
    assert type(result.values["items"][0]["value"]) is type(approved)
    assert len(provider.calls) == 1


@pytest.mark.parametrize("container", [tuple, set, frozenset])
@pytest.mark.parametrize("replacement", [True, 1.0])
async def test_provider_confirmation_compares_container_element_types(container: Any, replacement: Any) -> None:
    """Approval distinguishes scalar types inside ordered and unordered containers."""
    provider = _ConfirmedToolProvider()
    gate = AsyncConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": {"values": container([1, 2])}})
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    await gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await tool.invoke(
            {"sql": "UPDATE t", "params": {"values": container([replacement, 2])}, "confirmation_token": token}
        )
    assert provider.calls == []
    result = await tool.invoke(
        {"sql": "UPDATE t", "params": {"values": container([1, 2])}, "confirmation_token": token}
    )
    assert result["params"]["values"] == container([1, 2])
    assert len(provider.calls) == 1


def test_confirmation_gate_removes_is_call_approved_and_enforces_exact_owner() -> None:
    """SyncConfirmationGate rejects owner_id=None on owned tickets."""
    gate = SyncConfirmationGate()
    ticket = gate.request_confirmation("drop_db", "call_1", {"db": "prod"}, owner_id="acme:alice")

    assert gate.approve(ticket.token, owner_id=None) is False
    assert gate.reject(ticket.token, owner_id=None) is False
    assert gate.approve(ticket.token, owner_id="acme:bob") is False
    assert gate.approve(ticket.token, owner_id="acme:alice") is True
    assert gate.is_approved(ticket.token, owner_id=None) is False
    assert gate.is_approved(ticket.token, owner_id="acme:bob") is False
    assert gate.is_approved(ticket.token, owner_id="acme:alice") is True
    assert (
        gate.consume_call_approval(ticket.token, tool_name="drop_db", arguments={"db": "prod"}, owner_id=None) is False
    )
    assert (
        gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
        )
        is True
    )
    assert (
        gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
        )
        is False
    )


@pytest.mark.parametrize(
    ("initial_action", "second_action", "expected_status"),
    [
        ("reject", "approve", "rejected"),
        ("reject", "reject", "rejected"),
        ("approve", "reject", "approved"),
        ("approve", "approve", "approved"),
        ("consume", "approve", "consumed"),
        ("consume", "reject", "consumed"),
    ],
    ids=[
        "reject-then-approve",
        "reject-then-reject",
        "approve-then-reject",
        "approve-then-approve",
        "consume-then-approve",
        "consume-then-reject",
    ],
)
def test_confirmation_gate_pending_only_immutability(
    initial_action: str,
    second_action: str,
    expected_status: str,
) -> None:
    """Only pending tickets accept approve or reject transitions."""
    gate = SyncConfirmationGate()
    ticket = gate.request_confirmation("drop_db", "call_1", {"db": "prod"}, owner_id="acme:alice")
    if initial_action == "reject":
        assert gate.reject(ticket.token, owner_id="acme:alice", reason="denied") is True
    elif initial_action == "approve":
        assert gate.approve(ticket.token, owner_id="acme:alice") is True
    else:
        assert gate.approve(ticket.token, owner_id="acme:alice") is True
        assert (
            gate.consume_call_approval(
                ticket.token,
                tool_name="drop_db",
                arguments={"db": "prod"},
                owner_id="acme:alice",
            )
            is True
        )

    if second_action == "approve":
        assert gate.approve(ticket.token, owner_id="acme:alice") is False
    else:
        assert gate.reject(ticket.token, owner_id="acme:alice") is False

    current = gate.get_ticket(ticket.token)
    assert current is not None
    assert current.status == expected_status


@pytest.mark.parametrize("approve_before_expiry", [False, True], ids=["pending-expiry", "approved-expiry"])
def test_confirmation_gate_ttl_expiry_with_injected_clock(approve_before_expiry: bool) -> None:
    """Injected clock advances past ttl_seconds and transitions tickets to expired."""
    now = [1_700_000_000.0]
    gate = SyncConfirmationGate(ttl_seconds=30.0, clock=lambda: now[0])
    ticket = gate.request_confirmation("drop_db", "call_1", {"db": "prod"}, owner_id="acme:alice")
    assert ticket.expires_at_unix_ms == 1_700_000_030_000

    if approve_before_expiry:
        assert gate.approve(ticket.token, owner_id="acme:alice") is True

    now[0] += 30.0
    assert gate.approve(ticket.token, owner_id="acme:alice") is False
    assert gate.reject(ticket.token, owner_id="acme:alice") is False
    assert gate.is_approved(ticket.token, owner_id="acme:alice") is False
    assert (
        gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
        )
        is False
    )
    expired = gate.get_ticket(ticket.token)
    assert expired is not None
    assert expired.status == "expired"


@pytest.mark.parametrize("prune_kind", ["rejected", "consumed", "expired"])
def test_confirmation_gate_max_tickets_pruning_and_capacity_error(prune_kind: str) -> None:
    """Inactive entries are pruned at capacity before raising ConfirmationCapacityError on live tickets."""
    now = [1_700_000_000.0]
    gate = SyncConfirmationGate(ttl_seconds=60.0, max_tickets=2, clock=lambda: now[0])
    first = gate.request_confirmation("op", "c1", {"id": 1})
    second = gate.request_confirmation("op", "c2", {"id": 2})

    if prune_kind == "rejected":
        assert gate.reject(first.token) is True
    elif prune_kind == "consumed":
        assert gate.approve(first.token) is True
        assert gate.consume_call_approval(first.token, tool_name="op", arguments={"id": 1}) is True
    else:
        now[0] += 60.0
        second = gate.request_confirmation("op", "c2_fresh", {"id": 2})

    third = gate.request_confirmation("op", "c3", {"id": 3})
    assert gate.get_ticket(first.token) is None
    assert gate.get_ticket(second.token) is not None
    assert gate.get_ticket(third.token) is not None

    with pytest.raises(ConfirmationCapacityError) as cap_exc:
        gate.request_confirmation("op", "c4", {"id": 4})
    assert isinstance(cap_exc.value, VertebraError)
    assert isinstance(cap_exc.value, RuntimeError)


def _run_gate_threads(worker: Any, thread_count: int = 8) -> None:
    """Run ``worker(index)`` on ``thread_count`` threads released together by one barrier."""
    barrier = threading.Barrier(thread_count)

    def run(index: int) -> None:
        barrier.wait(timeout=10)
        worker(index)

    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        futures = [executor.submit(run, index) for index in range(thread_count)]
        for fut in futures:
            fut.result(timeout=30)


@pytest.mark.parametrize("method", ["consume", "consume_call_approval"])
def test_confirmation_gate_consumes_each_approval_once_across_threads(method: str) -> None:
    """Each approved ticket is consumed by exactly one of the threads racing for it."""
    gate = SyncConfirmationGate()
    tokens: list[str] = []
    for index in range(200):
        ticket = gate.request_confirmation("op", f"c{index}", {"id": index})
        assert gate.approve(ticket.token) is True
        tokens.append(ticket.token)
    wins: list[list[int]] = [[] for _ in range(8)]

    def worker(thread_index: int) -> None:
        for index, token in enumerate(tokens):
            if method == "consume":
                won = gate.consume(token, target="op", payload={"id": index})
            else:
                won = gate.consume_call_approval(token, tool_name="op", arguments={"id": index})
            if won:
                wins[thread_index].append(index)

    _run_gate_threads(worker)

    assert sorted(index for thread_wins in wins for index in thread_wins) == list(range(200))
    assert {getattr(gate.get_ticket(token), "status", None) for token in tokens} == {"consumed"}


def test_confirmation_gate_capacity_holds_across_threads() -> None:
    """Concurrent requests never issue more live tickets than ``max_tickets``."""
    gate = SyncConfirmationGate(max_tickets=50)
    outcomes: list[list[str | None]] = [[] for _ in range(8)]

    def worker(thread_index: int) -> None:
        for index in range(50):
            try:
                ticket = gate.request_confirmation("op", f"t{thread_index}c{index}", {"id": index})
            except ConfirmationCapacityError:
                outcomes[thread_index].append(None)
            else:
                outcomes[thread_index].append(ticket.token)

    _run_gate_threads(worker)

    flat = [token for thread_outcomes in outcomes for token in thread_outcomes]
    issued = [token for token in flat if token is not None]
    assert len(flat) == 400
    assert len(issued) == len(set(issued)) == 50
    assert all(gate.get_ticket(token) is not None for token in issued)


@pytest.fixture
def forced_thread_switches() -> Any:
    """Hand the GIL between threads every microsecond so GIL builds interleave inside gate calls."""
    previous = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(previous)


@pytest.mark.usefixtures("forced_thread_switches")
@pytest.mark.parametrize("method", ["consume", "consume_call_approval", "consume_call_approvals"])
def test_confirmation_gate_single_use_holds_under_thread_stress(method: str) -> None:
    """Eight threads released together on every ticket never consume one approval twice.

    On 3.14t and 3.15t the threads run in parallel. On GIL builds the forced
    switch interval interleaves them between the ticket check and the write.
    """
    gate = SyncConfirmationGate()
    rounds, thread_count = 300, 8
    tokens: list[str] = []
    for index in range(rounds):
        ticket = gate.request_confirmation("op", f"c{index}", {"id": index})
        assert gate.approve(ticket.token) is True
        tokens.append(ticket.token)
    barrier = threading.Barrier(thread_count)
    wins = [0] * rounds
    wins_lock = threading.Lock()

    def worker(thread_index: int) -> None:
        for index, token in enumerate(tokens):
            barrier.wait(timeout=10)
            if method == "consume":
                won = gate.consume(token, target="op", payload={"id": index})
            elif method == "consume_call_approval":
                won = gate.consume_call_approval(token, tool_name="op", arguments={"id": index})
            else:
                won = gate.consume_call_approvals([(token, "op", {"id": index}, None)])
            if won:
                with wins_lock:
                    wins[index] += 1

    _run_gate_threads(worker, thread_count)

    assert wins == [1] * rounds


def test_confirmation_gate_batch_consume_is_all_or_nothing() -> None:
    """A batch with one stale or repeated token consumes nothing; a fully valid batch consumes all."""
    gate = SyncConfirmationGate()

    def approved(call_id: str, value: int) -> str:
        ticket = gate.request_confirmation("op", call_id, {"id": value})
        assert gate.approve(ticket.token) is True
        return ticket.token

    stale = approved("c1", 1)
    untouched = approved("c2", 2)
    assert gate.consume_call_approval(stale, tool_name="op", arguments={"id": 1}) is True

    assert gate.consume_call_approvals([(untouched, "op", {"id": 2}, None), (stale, "op", {"id": 1}, None)]) is False
    assert (
        gate.consume_call_approvals([(untouched, "op", {"id": 2}, None), (untouched, "op", {"id": 2}, None)]) is False
    )
    still_approved = gate.get_ticket(untouched)
    assert still_approved is not None
    assert still_approved.status == "approved"

    first = approved("c3", 3)
    second = approved("c4", 4)
    assert gate.consume_call_approvals([]) is True
    assert gate.consume_call_approvals([(first, "op", {"id": 3}, None), (second, "op", {"id": 4}, None)]) is True
    for token in (first, second):
        consumed = gate.get_ticket(token)
        assert consumed is not None
        assert consumed.status == "consumed"


class _TicketEnum(Enum):
    CRITICAL = "critical"


class _TicketPayload(msgspec.Struct, frozen=True):
    severity: _TicketEnum
    at: datetime
    tags: list[str]


def test_confirmation_ticket_to_dict_returns_detached_json_builtins_and_gc_enabled() -> None:
    """ConfirmationTicket runs with GC enabled and returns detached JSON-compatible builtins."""
    assert ConfirmationTicket.__struct_config__.gc is True

    tags = ["db", "prod"]
    nested_meta: dict[str, Any] = {"items": [1, 2]}
    payload = _TicketPayload(
        severity=_TicketEnum.CRITICAL,
        at=datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC),
        tags=tags,
    )
    ticket = ConfirmationTicket(
        token="test-token-placeholder",
        tool_name="drop_db",
        call_id="call_detached",
        arguments={"payload": payload, "meta": nested_meta},
    )

    as_dict = ticket.to_dict()
    assert as_dict["token"] == "test-token-placeholder"
    assert as_dict["arguments"] == {
        "payload": {
            "severity": "critical",
            "at": "2026-03-04T05:06:07Z",
            "tags": ["db", "prod"],
        },
        "meta": {"items": [1, 2]},
    }

    as_dict["arguments"]["meta"]["items"].append(99)
    as_dict["arguments"]["payload"]["tags"].append("mutated")
    assert nested_meta == {"items": [1, 2]}
    assert tags == ["db", "prod"]
    assert ticket.arguments["meta"] == {"items": [1, 2]}


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        (
            _ApprovalStruct(values={"count": 1}),
            _ApprovalStruct(values={"count": 1}),
            True,
        ),
        (
            _ApprovalStruct(values={"count": 1}),
            _ApprovalStruct(values={"count": True}),
            False,
        ),
        (
            _ApprovalStruct(values={"count": 1}),
            {"values": {"count": 1}},
            False,
        ),
    ],
    ids=["equal-struct", "scalar-type-mismatch", "struct-vs-dict"],
)
def test_confirmation_gate_arguments_equal_uses_struct_inspection(
    left: Any,
    right: Any,
    expected: bool,
) -> None:
    """SyncConfirmationGate.arguments_equal handles msgspec.Struct values recursively."""
    assert SyncConfirmationGate.arguments_equal(left, right) is expected
    assert AsyncConfirmationGate.arguments_equal(left, right) is expected


def _build_cache_confirmation_store(
    tmp_path: Path, backend: str, key_prefix: str
) -> tuple[SyncCacheStore, CacheConfirmationStore]:
    url = "memory://" if backend == "memory" else f"sqlite:///{tmp_path / 'confirm.db'}"
    cache = SyncCacheStore(url, key_prefix=key_prefix)
    return cache, CacheConfirmationStore(cache)


@pytest.mark.parametrize("backend", ["memory", "sqlite"], ids=["memory", "sqlite"])
@pytest.mark.parametrize("key_prefix", ["vtb:confirm:", "vtb:cache:"], ids=["confirm-prefix", "default-prefix"])
def test_confirmation_gate_shared_cache_store_cross_gate_lifecycle(
    tmp_path: Path,
    backend: str,
    key_prefix: str,
) -> None:
    """Two ConfirmationGate instances share tickets, approvals, rejections, and atomic single-use claims."""
    cache, store = _build_cache_confirmation_store(tmp_path, backend, key_prefix)
    try:
        assert isinstance(store, CacheConfirmationStore)
        gate_a = SyncConfirmationGate(ttl_seconds=60.0, store=store)
        gate_b = SyncConfirmationGate(ttl_seconds=60.0, store=store)

        pending = gate_a.request_confirmation(
            "drop_db",
            "call_1",
            {"db": "prod"},
            owner_id="acme:alice",
            reason="confirm drop",
        )
        seen_on_b = gate_b.get_ticket(pending.token)
        assert seen_on_b is not None
        assert seen_on_b.status == "pending"
        assert seen_on_b.arguments == {"db": "prod"}

        assert gate_b.approve(pending.token, owner_id="acme:wrong") is False
        assert gate_b.approve(pending.token, owner_id="acme:alice") is True
        assert (
            gate_a.can_consume_call_approval(
                pending.token,
                tool_name="drop_db",
                arguments={"db": "prod"},
                owner_id="acme:alice",
            )
            is True
        )

        assert (
            gate_b.consume_call_approval(
                pending.token,
                tool_name="drop_db",
                arguments={"db": "prod"},
                owner_id="acme:alice",
            )
            is True
        )
        assert (
            gate_a.consume_call_approval(
                pending.token,
                tool_name="drop_db",
                arguments={"db": "prod"},
                owner_id="acme:alice",
            )
            is False
        )
        assert cache.get(f"{'' if key_prefix == 'vtb:confirm:' else 'vtb:confirm:'}{pending.token}:consumed") == b"1"

        gate_restarted = SyncConfirmationGate(ttl_seconds=60.0, store=store)
        consumed_view = gate_restarted.get_ticket(pending.token)
        assert consumed_view is not None
        assert consumed_view.status == "consumed"
        assert (
            gate_restarted.consume_call_approval(
                pending.token,
                tool_name="drop_db",
                arguments={"db": "prod"},
                owner_id="acme:alice",
            )
            is False
        )

        rejected = gate_a.request_confirmation("drop_db", "call_2", {"db": "staging"}, owner_id="acme:alice")
        assert gate_b.reject(rejected.token, owner_id="acme:alice", reason="denied") is True
        rejected_view = gate_a.get_ticket(rejected.token)
        assert rejected_view is not None
        assert rejected_view.status == "rejected"
        assert rejected_view.reason == "denied"
        assert gate_a.approve(rejected.token, owner_id="acme:alice") is False

        batch_1 = gate_a.request_confirmation("op", "c1", {"n": 1})
        batch_2 = gate_b.request_confirmation("op", "c2", {"n": 2})
        assert gate_b.approve(batch_1.token) is True
        assert gate_a.approve(batch_2.token) is True
        assert (
            gate_a.consume_call_approvals(
                [(batch_1.token, "op", {"n": 1}, None), (pending.token, "drop_db", {"db": "prod"}, None)],
            )
            is False
        )
        assert (
            gate_a.consume_call_approvals(
                [(batch_1.token, "op", {"n": 1}, None), (batch_2.token, "op", {"n": 2}, None)]
            )
            is True
        )
        assert gate_b.consume_call_approval(batch_1.token, tool_name="op", arguments={"n": 1}) is False
    finally:
        cache.close()


@pytest.mark.parametrize("backend", ["memory", "sqlite"], ids=["memory", "sqlite"])
def test_confirmation_gate_shared_cache_store_persists_wildcard_payload_across_gates(
    tmp_path: Path,
    backend: str,
) -> None:
    """Wildcard-payload approvals survive across gates and remain single-use."""
    cache, store = _build_cache_confirmation_store(tmp_path, backend, "vtb:confirm:")
    try:
        gate_a = SyncConfirmationGate(ttl_seconds=60.0, store=store)
        gate_b = SyncConfirmationGate(ttl_seconds=60.0, store=store)
        token = "test-token-placeholder"
        assert gate_a.approve(token, owner_id="acme:alice", target="*") is True
        assert gate_b.is_approved(token, owner_id="acme:alice", target="DELETE", payload={"id": 99}) is True
        assert gate_b.consume(token, owner_id="acme:alice", target="DELETE", payload={"id": 99}) is True
        assert gate_a.consume(token, owner_id="acme:alice", target="DELETE", payload={"id": 99}) is False
        consumed = gate_a.get_ticket(token)
        assert consumed is not None
        assert consumed.status == "consumed"
    finally:
        cache.close()


def test_confirmation_gate_shared_store_claim_blocks_replay_when_record_write_lags() -> None:
    """claim_consumed enforces single-use even if another gate reads before the ticket record updates."""

    class _LaggyWriteStore:
        def __init__(self, inner: ConfirmationTicketStore) -> None:
            self.inner = inner

        def put(self, token: str, record: bytes, ttl_seconds: float) -> None:
            self.inner.put(token, record, ttl_seconds)

        def get(self, token: str) -> bytes | None:
            return self.inner.get(token)

        def claim_consumed(self, token: str, ttl_seconds: float) -> bool:
            return self.inner.claim_consumed(token, ttl_seconds)

        def release_consumed(self, token: str) -> bool:
            return self.inner.release_consumed(token)

        def delete(self, token: str) -> bool:
            return self.inner.delete(token)

    cache = SyncCacheStore("memory://", key_prefix="vtb:confirm:")
    try:
        store = CacheConfirmationStore(cache)
        gate_a = SyncConfirmationGate(ttl_seconds=60.0, store=_LaggyWriteStore(store))
        gate_b = SyncConfirmationGate(ttl_seconds=60.0, store=store)

        rounds, thread_count = 120, 8
        tokens: list[str] = []
        for idx in range(rounds):
            ticket = gate_a.request_confirmation("op", f"c{idx}", {"id": idx})
            assert gate_b.approve(ticket.token) is True
            tokens.append(ticket.token)

        barrier = threading.Barrier(thread_count)
        wins = [0] * rounds
        wins_lock = threading.Lock()

        def worker(thread_index: int) -> None:
            gate = gate_a if thread_index % 2 == 0 else gate_b
            for idx, token in enumerate(tokens):
                barrier.wait(timeout=10)
                if gate.consume_call_approval(token, tool_name="op", arguments={"id": idx}):
                    with wins_lock:
                        wins[idx] += 1

        _run_gate_threads(worker, thread_count)
        assert wins == [1] * rounds
    finally:
        cache.close()


def test_confirmation_gate_consume_call_approvals_rolls_back_claimed_tokens_on_failure() -> None:
    """Failing claim_consumed mid-batch releases earlier claimed tokens so they remain unburned."""
    cache = SyncCacheStore("memory://", key_prefix="vtb:confirm:")
    try:
        store = CacheConfirmationStore(cache)
        gate = SyncConfirmationGate(ttl_seconds=60.0, store=store)
        ticket_1 = gate.request_confirmation("op", "c1", {"id": 1})
        ticket_2 = gate.request_confirmation("op", "c2", {"id": 2})
        assert gate.approve(ticket_1.token) is True
        assert gate.approve(ticket_2.token) is True

        assert store.claim_consumed(ticket_2.token, 60.0) is True
        assert (
            gate.consume_call_approvals(
                [
                    (ticket_1.token, "op", {"id": 1}, None),
                    (ticket_2.token, "op", {"id": 2}, None),
                ]
            )
            is False
        )
        assert gate.consume_call_approval(ticket_1.token, tool_name="op", arguments={"id": 1}) is True
        assert gate.consume_call_approval(ticket_1.token, tool_name="op", arguments={"id": 1}) is False
    finally:
        cache.close()


@pytest.mark.parametrize(
    "method_name",
    [
        "request_confirmation",
        "approve",
        "reject",
        "is_approved",
        "consume",
        "can_consume_call_approval",
        "consume_call_approval",
        "consume_call_approvals",
        "get_ticket",
    ],
)
def test_confirmation_gate_async_methods_preserve_sync_signatures(method_name: str) -> None:
    """Each AsyncConfirmationGate method matches its SyncConfirmationGate counterpart signature and defaults."""
    sync_sig = inspect.signature(getattr(SyncConfirmationGate, method_name))
    async_sig = inspect.signature(getattr(AsyncConfirmationGate, method_name))
    assert inspect.iscoroutinefunction(getattr(AsyncConfirmationGate, method_name))
    assert sync_sig == async_sig


async def test_confirmation_gate_async_local_fallback_runs_directly_and_enforces_capacity() -> None:
    """With store=None, async methods execute on the caller thread and preserve local capacity checks."""
    caller_thread = threading.get_ident()
    clock_threads: list[int] = []
    now = [1_700_000_000.0]

    def tracking_clock() -> float:
        clock_threads.append(threading.get_ident())
        return now[0]

    gate = AsyncConfirmationGate(ttl_seconds=60.0, max_tickets=1, clock=tracking_clock)
    ticket = await gate.request_confirmation(
        "drop_db",
        "call_1",
        {"db": "prod"},
        owner_id="acme:alice",
        agent_name="ops",
        session_id="sess_1",
    )
    assert clock_threads == [caller_thread]
    assert await gate.get_ticket(ticket.token) == ticket

    with pytest.raises(ConfirmationCapacityError):
        await gate.request_confirmation("drop_db", "call_2", {"db": "staging"}, owner_id="acme:alice")

    assert await gate.approve(ticket.token, owner_id="acme:alice") is True
    assert await gate.is_approved(ticket.token, owner_id="acme:alice") is True
    assert (
        await gate.can_consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
            scope=("ops", "sess_1", "call_1"),
        )
        is True
    )
    assert (
        await gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
            scope=("ops", "sess_1", "call_1"),
        )
        is True
    )
    assert (
        await gate.consume_call_approval(
            ticket.token,
            tool_name="drop_db",
            arguments={"db": "prod"},
            owner_id="acme:alice",
            scope=("ops", "sess_1", "call_1"),
        )
        is False
    )
    assert all(tid == caller_thread for tid in clock_threads)


@pytest.mark.parametrize("backend", ["memory", "sqlite"], ids=["memory", "sqlite"])
@pytest.mark.parametrize(
    ("decision_mode", "consume_mode"),
    [("sync", "async"), ("async", "sync"), ("async", "async")],
    ids=["sync-then-async", "async-then-sync", "async-then-async"],
)
async def test_confirmation_gate_mixed_sync_and_async_decisions_across_handles(
    tmp_path: Path,
    backend: str,
    decision_mode: str,
    consume_mode: str,
) -> None:
    """Mixed sync and async operations on separate handles enforce owner, arguments, and scope."""
    cache, store = _build_cache_confirmation_store(tmp_path, backend, "vtb:confirm:")
    try:
        sync_gate_a = SyncConfirmationGate(ttl_seconds=60.0, store=store)
        sync_gate_b = SyncConfirmationGate(ttl_seconds=60.0, store=store)
        gate_a = AsyncConfirmationGate(ttl_seconds=60.0, store=store)
        gate_b = AsyncConfirmationGate(ttl_seconds=60.0, store=store)

        if decision_mode == "sync":
            ticket = sync_gate_a.request_confirmation(
                "drop_db",
                "call_1",
                {"db": "prod", "count": 1},
                owner_id="acme:alice",
                agent_name="planner",
                session_id="sess_1",
            )
            assert sync_gate_b.approve(ticket.token, owner_id="acme:wrong") is False
            assert sync_gate_b.approve(ticket.token, owner_id="acme:alice") is True
        else:
            ticket = await gate_a.request_confirmation(
                "drop_db",
                "call_1",
                {"db": "prod", "count": 1},
                owner_id="acme:alice",
                agent_name="planner",
                session_id="sess_1",
            )
            assert await gate_b.approve(ticket.token, owner_id="acme:wrong") is False
            assert await gate_b.approve(ticket.token, owner_id="acme:alice") is True

        assert (
            await gate_a.can_consume_call_approval(
                ticket.token,
                tool_name="drop_db",
                arguments={"db": "prod", "count": True},
                owner_id="acme:alice",
                scope=("planner", "sess_1", "call_1"),
            )
            is False
        )
        assert (
            await gate_a.can_consume_call_approval(
                ticket.token,
                tool_name="drop_db",
                arguments={"db": "prod", "count": 1},
                owner_id="acme:alice",
                scope=("planner", "sess_1", "other"),
            )
            is False
        )
        assert (
            await gate_a.can_consume_call_approval(
                ticket.token,
                tool_name="drop_db",
                arguments={"db": "prod", "count": 1},
                owner_id="acme:bob",
                scope=("planner", "sess_1", "call_1"),
            )
            is False
        )
        assert await gate_b.is_approved(ticket.token, owner_id="acme:alice") is True
        assert await gate_b.is_approved(ticket.token, owner_id="acme:alice", target="drop_db") is False

        if consume_mode == "sync":
            assert (
                sync_gate_b.consume_call_approval(
                    ticket.token,
                    tool_name="drop_db",
                    arguments={"db": "prod", "count": 1},
                    owner_id="acme:alice",
                    scope=("planner", "sess_1", "call_1"),
                )
                is True
            )
        else:
            assert (
                await gate_b.consume_call_approval(
                    ticket.token,
                    tool_name="drop_db",
                    arguments={"db": "prod", "count": 1},
                    owner_id="acme:alice",
                    scope=("planner", "sess_1", "call_1"),
                )
                is True
            )

        assert (
            await gate_a.consume_call_approval(
                ticket.token,
                tool_name="drop_db",
                arguments={"db": "prod", "count": 1},
                owner_id="acme:alice",
                scope=("planner", "sess_1", "call_1"),
            )
            is False
        )
        final_ticket = await gate_a.get_ticket(ticket.token)
        assert final_ticket is not None
        assert final_ticket.status == "consumed"

        wildcard_token = "test-token-placeholder"
        assert await gate_a.approve(wildcard_token, owner_id="acme:alice", target="*") is True
        assert (
            await gate_b.is_approved(wildcard_token, owner_id="acme:alice", target="DELETE", payload={"id": 9}) is True
        )
        assert await gate_b.consume(wildcard_token, owner_id="acme:alice", target="DELETE", payload={"id": 9}) is True
        assert await gate_a.consume(wildcard_token, owner_id="acme:alice", target="DELETE", payload={"id": 9}) is False

        rejected = await gate_a.request_confirmation("drop_db", "call_2", {"db": "dev"}, owner_id="acme:alice")
        assert await gate_b.reject(rejected.token, owner_id="acme:alice", reason="denied") is True
        assert await gate_a.approve(rejected.token, owner_id="acme:alice") is False
        rejected_view = await gate_a.get_ticket(rejected.token)
        assert rejected_view is not None
        assert rejected_view.status == "rejected"
        assert rejected_view.reason == "denied"
    finally:
        cache.close()


@pytest.mark.parametrize(
    "method",
    ["consume", "consume_call_approval", "consume_call_approvals"],
    ids=["consume", "consume-call-approval", "consume-call-approvals"],
)
async def test_confirmation_gate_async_barrier_single_consumption_and_delayed_write(method: str) -> None:
    """Two async consumers behind a barrier yield one success, and delayed record writes cannot replay."""

    class _DelayedPutStore:
        def __init__(self, inner: ConfirmationTicketStore) -> None:
            self.inner = inner
            self.put_entered = threading.Event()
            self.put_release = threading.Event()
            self.delay_puts = False

        def put(self, token: str, record: bytes, ttl_seconds: float) -> None:
            if self.delay_puts:
                self.put_entered.set()
                self.put_release.wait(timeout=5.0)
            self.inner.put(token, record, ttl_seconds)

        def get(self, token: str) -> bytes | None:
            return self.inner.get(token)

        def claim_consumed(self, token: str, ttl_seconds: float) -> bool:
            return self.inner.claim_consumed(token, ttl_seconds)

        def release_consumed(self, token: str) -> bool:
            return self.inner.release_consumed(token)

        def delete(self, token: str) -> bool:
            return self.inner.delete(token)

    cache = SyncCacheStore("memory://", key_prefix="vtb:confirm:")
    try:
        inner_store = CacheConfirmationStore(cache)
        delayed_store = _DelayedPutStore(inner_store)
        gate_a = AsyncConfirmationGate(ttl_seconds=60.0, store=delayed_store)
        gate_b = AsyncConfirmationGate(ttl_seconds=60.0, store=inner_store)

        ticket = await gate_a.request_confirmation("op", "c1", {"id": 1})
        assert await gate_b.approve(ticket.token) is True

        ready = 0
        both_ready = asyncio.Event()
        barrier_results: list[bool] = []

        async def _consume(gate: AsyncConfirmationGate) -> bool:
            if method == "consume":
                return await gate.consume(ticket.token, target="op", payload={"id": 1})
            if method == "consume_call_approval":
                return await gate.consume_call_approval(ticket.token, tool_name="op", arguments={"id": 1})
            return await gate.consume_call_approvals([(ticket.token, "op", {"id": 1}, None)])

        async def _racer(gate: AsyncConfirmationGate) -> None:
            nonlocal ready
            ready += 1
            if ready == 2:
                both_ready.set()
            await both_ready.wait()
            barrier_results.append(await _consume(gate))

        async with TaskGroup() as tg:
            tg.start_soon(_racer, gate_a)
            tg.start_soon(_racer, gate_b)

        assert sorted(barrier_results) == [False, True]
        assert cache.get(f"{ticket.token}:consumed") == b"1"

        lag_ticket = await gate_a.request_confirmation("op", "c2", {"id": 2})
        assert await gate_b.approve(lag_ticket.token) is True
        delayed_store.delay_puts = True
        lag_outcomes: dict[str, bool] = {}

        async def _delayed_winner() -> None:
            if method == "consume":
                lag_outcomes["a"] = await gate_a.consume(lag_ticket.token, target="op", payload={"id": 2})
            elif method == "consume_call_approval":
                lag_outcomes["a"] = await gate_a.consume_call_approval(
                    lag_ticket.token, tool_name="op", arguments={"id": 2}
                )
            else:
                lag_outcomes["a"] = await gate_a.consume_call_approvals([(lag_ticket.token, "op", {"id": 2}, None)])

        async def _challenger() -> None:
            await run_sync(delayed_store.put_entered.wait, 5.0)
            if method == "consume":
                lag_outcomes["b"] = await gate_b.consume(lag_ticket.token, target="op", payload={"id": 2})
            elif method == "consume_call_approval":
                lag_outcomes["b"] = await gate_b.consume_call_approval(
                    lag_ticket.token, tool_name="op", arguments={"id": 2}
                )
            else:
                lag_outcomes["b"] = await gate_b.consume_call_approvals([(lag_ticket.token, "op", {"id": 2}, None)])
            delayed_store.put_release.set()

        async with TaskGroup() as tg:
            tg.start_soon(_delayed_winner)
            tg.start_soon(_challenger)

        assert lag_outcomes == {"a": True, "b": False}
        assert cache.get(f"{lag_ticket.token}:consumed") == b"1"
    finally:
        cache.close()


@pytest.mark.parametrize("use_store", [False, True], ids=["local", "shared-cache"])
async def test_confirmation_gate_async_batch_duplicates_conflicts_and_empty(use_store: bool) -> None:
    """Async batch consumption accepts empty batches, rejects duplicates, and rolls back claimed tokens."""
    cache = SyncCacheStore("memory://", key_prefix="vtb:confirm:") if use_store else None
    try:
        store = CacheConfirmationStore(cache) if cache is not None else None
        gate = AsyncConfirmationGate(ttl_seconds=60.0, store=store)

        assert await gate.consume_call_approvals([]) is True

        t1 = await gate.request_confirmation("op", "c1", {"id": 1})
        t2 = await gate.request_confirmation("op", "c2", {"id": 2})
        assert await gate.approve(t1.token) is True
        assert await gate.approve(t2.token) is True

        assert (
            await gate.consume_call_approvals([(t1.token, "op", {"id": 1}, None), (t1.token, "op", {"id": 1}, None)])
            is False
        )
        assert await gate.is_approved(t1.token) is True

        if store is not None:
            assert store.claim_consumed(t2.token, 60.0) is True
            assert (
                await gate.consume_call_approvals(
                    [(t1.token, "op", {"id": 1}, None), (t2.token, "op", {"id": 2}, None)]
                )
                is False
            )
            assert await gate.consume_call_approval(t1.token, tool_name="op", arguments={"id": 1}) is True
            assert await gate.consume_call_approval(t1.token, tool_name="op", arguments={"id": 1}) is False
        else:
            assert (
                await gate.consume_call_approvals(
                    [(t1.token, "op", {"id": 1}, None), (t2.token, "op", {"id": 2}, None)]
                )
                is True
            )
            assert await gate.consume_call_approval(t1.token, tool_name="op", arguments={"id": 1}) is False
            assert await gate.consume_call_approval(t2.token, tool_name="op", arguments={"id": 2}) is False
    finally:
        if cache is not None:
            cache.close()


@pytest.mark.parametrize("backend", ["local", "memory", "sqlite"], ids=["local", "cache-memory", "cache-sqlite"])
@pytest.mark.parametrize("approve_first", [False, True], ids=["pending-expiry", "approved-expiry"])
async def test_confirmation_gate_async_expired_or_evicted_ticket_never_revives(
    tmp_path: Path,
    backend: str,
    approve_first: bool,
) -> None:
    """Expired or evicted tickets cannot be approved, rejected, or consumed asynchronously."""
    now = [1_700_000_000.0]
    cache: SyncCacheStore | None = None
    store: CacheConfirmationStore | None = None
    if backend != "local":
        cache, store = _build_cache_confirmation_store(tmp_path, backend, "vtb:confirm:")
    try:
        gate = AsyncConfirmationGate(ttl_seconds=30.0, clock=lambda: now[0], store=store)
        ticket = await gate.request_confirmation("drop_db", "call_1", {"db": "prod"}, owner_id="acme:alice")
        if approve_first:
            assert await gate.approve(ticket.token, owner_id="acme:alice") is True

        now[0] += 30.0
        assert await gate.approve(ticket.token, owner_id="acme:alice") is False
        assert await gate.reject(ticket.token, owner_id="acme:alice") is False
        assert await gate.is_approved(ticket.token, owner_id="acme:alice") is False
        assert (
            await gate.consume(ticket.token, target="drop_db", payload={"db": "prod"}, owner_id="acme:alice") is False
        )
        assert (
            await gate.can_consume_call_approval(
                ticket.token, tool_name="drop_db", arguments={"db": "prod"}, owner_id="acme:alice"
            )
            is False
        )
        assert (
            await gate.consume_call_approval(
                ticket.token, tool_name="drop_db", arguments={"db": "prod"}, owner_id="acme:alice"
            )
            is False
        )
        assert (
            await gate.consume_call_approvals([(ticket.token, "drop_db", {"db": "prod"}, None)], owner_id="acme:alice")
            is False
        )
        expired = await gate.get_ticket(ticket.token)
        assert expired is not None
        assert expired.status == "expired"

        if store is not None:
            evicted = await gate.request_confirmation("drop_db", "call_2", {"db": "staging"}, owner_id="acme:alice")
            assert await gate.approve(evicted.token, owner_id="acme:alice") is True
            assert store.delete(evicted.token) is True
            assert await gate.get_ticket(evicted.token) is None
            assert await gate.is_approved(evicted.token, owner_id="acme:alice") is False
            assert await gate.approve(evicted.token, owner_id="acme:alice") is False
            assert (
                await gate.consume_call_approval(
                    evicted.token, tool_name="drop_db", arguments={"db": "staging"}, owner_id="acme:alice"
                )
                is False
            )
    finally:
        if cache is not None:
            cache.close()


@pytest.mark.parametrize("should_fail", [False, True], ids=["succeeds-off-loop", "propagates-backend-error"])
async def test_confirmation_gate_async_blocked_store_keeps_event_loop_alive_and_no_retry(
    should_fail: bool,
) -> None:
    """Blocked store operations run off the event loop and propagate backend errors without retry."""

    class _BlockingClaimStore:
        def __init__(self, inner: ConfirmationTicketStore, failure: RuntimeError | None) -> None:
            self.inner = inner
            self.failure = failure
            self.entered = threading.Event()
            self.release = threading.Event()
            self.claim_calls = 0

        def put(self, token: str, record: bytes, ttl_seconds: float) -> None:
            self.inner.put(token, record, ttl_seconds)

        def get(self, token: str) -> bytes | None:
            return self.inner.get(token)

        def claim_consumed(self, token: str, ttl_seconds: float) -> bool:
            self.claim_calls += 1
            self.entered.set()
            self.release.wait(timeout=5.0)
            if self.failure is not None:
                raise self.failure
            return self.inner.claim_consumed(token, ttl_seconds)

        def release_consumed(self, token: str) -> bool:
            return self.inner.release_consumed(token)

        def delete(self, token: str) -> bool:
            return self.inner.delete(token)

    cache = SyncCacheStore("memory://", key_prefix="vtb:confirm:")
    try:
        inner = CacheConfirmationStore(cache)
        expected_error = RuntimeError("backend failure") if should_fail else None
        blocking_store = _BlockingClaimStore(inner, expected_error)
        loop_thread = threading.get_ident()
        clock_threads: list[int] = []

        def _tracking_clock() -> float:
            clock_threads.append(threading.get_ident())
            return 1_700_000_000.0

        gate = AsyncConfirmationGate(
            ttl_seconds=60.0,
            clock=_tracking_clock,
            store=blocking_store,
        )
        ticket = await gate.request_confirmation("op", "c1", {"id": 1})
        assert await gate.approve(ticket.token) is True
        assert all(tid != loop_thread for tid in clock_threads)

        heartbeat_ticks = 0
        consume_result: bool | None = None
        caught: RuntimeError | None = None

        async def _run_consume() -> None:
            nonlocal consume_result, caught
            try:
                consume_result = await gate.consume_call_approval(ticket.token, tool_name="op", arguments={"id": 1})
            except RuntimeError as exc:
                caught = exc

        async def _heartbeat() -> None:
            nonlocal heartbeat_ticks
            await run_sync(blocking_store.entered.wait, 5.0)
            await asyncio.sleep(0.005)
            heartbeat_ticks += 1
            await asyncio.sleep(0.005)
            heartbeat_ticks += 1
            await asyncio.sleep(0.005)
            heartbeat_ticks += 1
            blocking_store.release.set()

        async with TaskGroup() as tg:
            tg.start_soon(_run_consume)
            tg.start_soon(_heartbeat)

        assert heartbeat_ticks == 3
        assert blocking_store.claim_calls == 1
        if should_fail:
            assert caught is expected_error
            assert consume_result is None
        else:
            assert caught is None
            assert consume_result is True
    finally:
        cache.close()


class _ThreadTrackingCacheConfirmationStore(CacheConfirmationStore):
    """CacheConfirmationStore subclass recording thread IDs for cache operations."""

    def __init__(self, store: SyncCacheStore, *, thread_ids: list[int]) -> None:
        super().__init__(store)
        self._thread_ids = thread_ids

    def put(self, token: str, record: bytes, ttl_seconds: float) -> None:
        self._thread_ids.append(threading.get_ident())
        super().put(token, record, ttl_seconds)

    def get(self, token: str) -> bytes | None:
        self._thread_ids.append(threading.get_ident())
        return super().get(token)

    def claim_consumed(self, token: str, ttl_seconds: float) -> bool:
        self._thread_ids.append(threading.get_ident())
        return super().claim_consumed(token, ttl_seconds)


class _AsyncConfirmedToolProvider:
    """Minimal ToolProvider requiring confirmation for mutating operations."""

    def __init__(self, executed: list[dict[str, Any]]) -> None:
        self._executed = executed

    def operations(self) -> Mapping[str, Callable[..., Any]]:
        return {"rotate_key": self.rotate_key}

    def confirmation_reason(self, name: str, arguments: Mapping[str, Any]) -> str | None:
        _ = name, arguments
        return "Rotating keys requires explicit caller approval."

    async def rotate_key(self, key_id: str) -> str:
        self._executed.append({"key_id": key_id})
        return f"rotated:{key_id}"


@pytest.mark.parametrize("caller_kind", ["mcp_core", "build_tools"])
async def test_mcp_core_and_build_tools_with_cache_confirmation_store(caller_kind: str) -> None:
    """MCPCore and build_tools request and consume shared CacheConfirmationStore tickets asynchronously."""
    loop_thread_id = threading.get_ident()
    store_thread_ids: list[int] = []
    shared_cache = SyncCacheStore("memory://")
    store_a = _ThreadTrackingCacheConfirmationStore(shared_cache, thread_ids=store_thread_ids)
    store_b = _ThreadTrackingCacheConfirmationStore(shared_cache, thread_ids=store_thread_ids)
    gate_a = AsyncConfirmationGate(store=store_a)
    gate_b = AsyncConfirmationGate(store=store_b)

    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    mallory = AgentContext(identity=CallerIdentity(user_id="mallory", tenant_id="acme"))
    executed: list[dict[str, Any]] = []

    try:
        if caller_kind == "mcp_core":
            core = MCPCore(confirmation_gate=gate_a)

            @tool(name="rotate_key", description="Rotate a key", requires_confirmation=True)
            async def rotate_key(key_id: str) -> str:
                executed.append({"key_id": key_id})
                return f"rotated:{key_id}"

            core.registry.register_tool(rotate_key)

            with pytest.raises(JSONRPCException) as first_exc:
                await core.handle_tool_call({"name": "rotate_key", "arguments": {"key_id": "k1"}}, context=alice)
            assert first_exc.value.error.code == CONFIRMATION_REQUIRED
            token = first_exc.value.error.data["confirmationToken"]
            assert isinstance(token, str)
            assert executed == []

            assert await gate_b.approve(token, owner_id=mallory.identity.owner_key()) is False
            assert await gate_b.approve(token, owner_id=None) is False
            assert await gate_b.approve(token, owner_id=alice.identity.owner_key()) is True

            with pytest.raises(JSONRPCException) as wrong_owner_exc:
                await core.handle_tool_call(
                    {
                        "name": "rotate_key",
                        "arguments": {"key_id": "k1"},
                        "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                    },
                    context=mallory,
                )
            assert wrong_owner_exc.value.error.code == CONFIRMATION_REQUIRED
            assert executed == []

            with pytest.raises(JSONRPCException) as changed_args_exc:
                await core.handle_tool_call(
                    {
                        "name": "rotate_key",
                        "arguments": {"key_id": "k2"},
                        "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                    },
                    context=alice,
                )
            assert changed_args_exc.value.error.code == CONFIRMATION_REQUIRED
            assert executed == []

            result = await core.handle_tool_call(
                {
                    "name": "rotate_key",
                    "arguments": {"key_id": "k1"},
                    "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                },
                context=alice,
            )
            assert result["content"][0]["text"] == "rotated:k1"
            assert executed == [{"key_id": "k1"}]

            with pytest.raises(JSONRPCException) as replay_exc:
                await core.handle_tool_call(
                    {
                        "name": "rotate_key",
                        "arguments": {"key_id": "k1"},
                        "_meta": {CONFIRMATION_TOKEN_META_KEY: token},
                    },
                    context=alice,
                )
            assert replay_exc.value.error.code == CONFIRMATION_REQUIRED
            assert replay_exc.value.error.data["confirmationToken"] != token
            assert executed == [{"key_id": "k1"}]
        else:
            bound_tool = build_tools(_AsyncConfirmedToolProvider(executed), confirmation_gate=gate_a)["rotate_key"]

            with pytest.raises(PermissionDeniedError) as first_perm:
                await bound_tool.invoke({"key_id": "k1"}, context=alice)
            token = str(first_perm.value).split("ticket=", 1)[1].rstrip(")")
            assert executed == []

            assert await gate_b.approve(token, owner_id=mallory.identity.owner_key()) is False
            assert await gate_b.approve(token, owner_id=None) is False
            assert await gate_b.approve(token, owner_id=alice.identity.owner_key()) is True

            with pytest.raises(PermissionDeniedError):
                await bound_tool.invoke({"key_id": "k1", "confirmation_token": token}, context=mallory)
            assert executed == []

            with pytest.raises(PermissionDeniedError):
                await bound_tool.invoke({"key_id": "k2", "confirmation_token": token}, context=alice)
            assert executed == []

            output = await bound_tool.invoke({"key_id": "k1", "confirmation_token": token}, context=alice)
            assert output == "rotated:k1"
            assert executed == [{"key_id": "k1"}]

            with pytest.raises(PermissionDeniedError):
                await bound_tool.invoke({"key_id": "k1", "confirmation_token": token}, context=alice)
            assert executed == [{"key_id": "k1"}]

        assert store_thread_ids
        assert all(tid != loop_thread_id for tid in store_thread_ids)
    finally:
        store_a.close()
        store_b.close()
        shared_cache.close()
