"""Unit tests for ConfirmationGate, approval binding, and provider confirmation tools."""

import asyncio
import dataclasses
import sys
import threading
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import Any

import msgspec
import pytest

from tests.unit.agent._doubles import DummyMockModel
from vertebra.agent import (
    Agent,
    AgentContext,
    AgentRuntime,
    CallerIdentity,
    ConfirmationGate,
    ModelDelta,
    PermissionDeniedError,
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
from vertebra.cache import SyncCacheStore
from vertebra.db.driver import DatabaseError
from vertebra.typing import ToolPolicyError, VertebraError


@pytest.mark.anyio
async def test_confirmation_gate_pause_and_approval() -> None:
    """Verify tools requiring confirmation pause the turn until approved."""
    gate = ConfirmationGate()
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
    approved = gate.approve(token)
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


@pytest.mark.anyio
async def test_provider_confirmation_binds_arguments_defaults_and_trusted_owner() -> None:
    """Approval binds deep-copied canonical arguments and injected caller identity."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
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
    ticket = gate.get_ticket(token)
    assert ticket is not None
    assert ticket.arguments == {"sql": "UPDATE t", "params": {"ids": [1]}, "limit": 10}
    assert ticket.owner_id == "default:alice"
    assert ticket.call_id == "call-query"
    params["ids"].append(2)
    assert ticket.arguments["params"] == {"ids": [1]}
    assert gate.approve(token) is False
    assert gate.approve(token, owner_id="default:alice") is True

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

    consumed_ticket = gate.get_ticket(token)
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


@pytest.mark.anyio
@pytest.mark.parametrize("token_kind", ["missing", "unknown", "pending", "rejected", "wrong-tool", "wrong-arguments"])
async def test_provider_confirmation_denies_invalid_tickets(token_kind: str) -> None:
    """Only actual approved tickets for the same operation and arguments execute."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
    token: str | None = None
    if token_kind == "unknown":
        token = "unknown-token"
    elif token_kind != "missing":
        ticket = gate.request_confirmation(
            "other" if token_kind == "wrong-tool" else "query",
            "call-query",
            {"sql": "UPDATE other" if token_kind == "wrong-arguments" else "UPDATE t", "params": None, "limit": 10},
        )
        token = ticket.token
        if token_kind == "rejected":
            gate.reject(token)
        elif token_kind != "pending":
            gate.approve(token)
    with pytest.raises(PermissionDeniedError):
        await build_tools(provider, confirmation_gate=gate)["query"].invoke(
            {"sql": "UPDATE t", "confirmation_token": token}
        )
    assert provider.calls == []


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_provider_tools_translate_explicit_policy_errors() -> None:
    """Explicit ToolPolicyError refusals translate to PermissionDeniedError."""
    provider = _ConfirmedToolProvider()
    tool = build_tools(provider)["query"]
    provider.failure = ToolPolicyError("policy limit")
    with pytest.raises(PermissionDeniedError, match="policy limit"):
        await tool.invoke({"sql": "SELECT 1"})


@pytest.mark.anyio
async def test_provider_execution_uses_isolated_approved_arguments() -> None:
    """Caller mutations after authorization cannot change parameters awaiting execution."""
    entered = asyncio.Event()
    resume = asyncio.Event()

    class PausedProvider(_ConfirmedToolProvider):
        async def query(self, sql: str, params: dict[str, Any] | None = None, limit: int = 10) -> dict[str, Any]:
            entered.set()
            await resume.wait()
            return {"sql": sql, "params": params, "limit": limit}

    gate = ConfirmationGate()
    tool = build_tools(PausedProvider(), confirmation_gate=gate)["query"]
    params = {"ids": [1]}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": params})
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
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
    ticket = gate.get_ticket(token)
    assert ticket is not None
    assert ticket.arguments["params"] == {"ids": [1]}


@pytest.mark.anyio
@pytest.mark.parametrize("approved,replacement", [(1, True), (True, 1), (1, 1.0), (1.0, 1)])
async def test_provider_confirmation_distinguishes_nested_scalar_types(approved: Any, replacement: Any) -> None:
    """Equal Python scalars with different native bind types require separate approval."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    original = {"sql": "UPDATE t", "params": {"group": [{"value": approved}], "other": 2}}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke(original)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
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


@pytest.mark.anyio
@pytest.mark.parametrize("record_type", ["struct", "dataclass"])
@pytest.mark.parametrize("approved,replacement", [(1, True), (1, 1.0)])
async def test_provider_confirmation_compares_converted_record_fields(
    record_type: str, approved: Any, replacement: Any
) -> None:
    """Converted records retain recursive field types when binding approval."""
    provider = _RecordConfirmedProvider(record_type)
    gate = ConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    original = {"sql": "UPDATE t", "record": {"values": {"items": [{"value": approved}], "other": 2}}}
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke(original)
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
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


@pytest.mark.anyio
@pytest.mark.parametrize("container", [tuple, set, frozenset])
@pytest.mark.parametrize("replacement", [True, 1.0])
async def test_provider_confirmation_compares_container_element_types(container: Any, replacement: Any) -> None:
    """Approval distinguishes scalar types inside ordered and unordered containers."""
    provider = _ConfirmedToolProvider()
    gate = ConfirmationGate()
    tool = build_tools(provider, confirmation_gate=gate)["query"]
    with pytest.raises(PermissionDeniedError) as exc:
        await tool.invoke({"sql": "UPDATE t", "params": {"values": container([1, 2])}})
    token = str(exc.value).split("ticket=", 1)[1].rstrip(")")
    gate.approve(token)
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
    """ConfirmationGate rejects owner_id=None on owned tickets."""
    gate = ConfirmationGate()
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
    gate = ConfirmationGate()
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
    gate = ConfirmationGate(ttl_seconds=30.0, clock=lambda: now[0])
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
    gate = ConfirmationGate(ttl_seconds=60.0, max_tickets=2, clock=lambda: now[0])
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
    gate = ConfirmationGate()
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
    gate = ConfirmationGate(max_tickets=50)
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
    gate = ConfirmationGate()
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
    gate = ConfirmationGate()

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
    """ConfirmationGate.arguments_equal handles msgspec.Struct values recursively."""
    assert ConfirmationGate.arguments_equal(left, right) is expected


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
        gate_a = ConfirmationGate(ttl_seconds=60.0, store=store)
        gate_b = ConfirmationGate(ttl_seconds=60.0, store=store)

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

        gate_restarted = ConfirmationGate(ttl_seconds=60.0, store=store)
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
        gate_a = ConfirmationGate(ttl_seconds=60.0, store=store)
        gate_b = ConfirmationGate(ttl_seconds=60.0, store=store)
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
        gate_a = ConfirmationGate(ttl_seconds=60.0, store=_LaggyWriteStore(store))
        gate_b = ConfirmationGate(ttl_seconds=60.0, store=store)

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
        gate = ConfirmationGate(ttl_seconds=60.0, store=store)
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
