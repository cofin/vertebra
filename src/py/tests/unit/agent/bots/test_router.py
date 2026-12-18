"""Unit tests for unified bot structs, HITL ID codecs, and owner-scoped BotRouter."""

import gc
from collections.abc import Mapping
from typing import Any

import msgspec
import pytest

from tests.unit.agent._doubles import DummyMockModel
from vertebra.agent.agents import Agent
from vertebra.agent.bots import (
    BotActionButton,
    BotActionKind,
    BotConfig,
    BotError,
    BotInteraction,
    BotMessage,
    BotPlatform,
    BotResponse,
    BotRouter,
    BotVerificationStatus,
    BotWebhookResponse,
    build_request_input_response,
    encode_hitl_action_id,
    format_bot_owner_id,
    format_bot_session_id,
    parse_hitl_action_id,
)
from vertebra.agent.confirmation import AsyncConfirmationGate, CacheConfirmationStore
from vertebra.agent.core import AgentContext, Tool
from vertebra.agent.runtime import AgentRuntime, ModelDelta
from vertebra.agent.sessions import BufferedSessionStore, MemorySessionStore
from vertebra.agent.workflow import Edge, RequestInput, Workflow, WorkflowContext, WorkflowEngine, node
from vertebra.agent.workflow_store import MemoryWorkflowCheckpointStore
from vertebra.cache import SyncCacheStore


class _ApprovalForm(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    decision: str
    note: str = ""


@pytest.mark.parametrize(
    ("platform", "workspace_id", "user_id", "expected_owner"),
    [
        ("slack", "T123", "U456", "slack%3AT123:U456"),
        ("discord", "G999", "D888", "discord%3AG999:D888"),
        ("discord", "", "D888", "discord%3Adm:D888"),
        ("discord", "   ", "D888", "discord%3Adm:D888"),
        ("gchat", "spaces/A", "users/1", "gchat%3Aspaces%2FA:users%2F1"),
        ("slack", "a:b", "c", "slack%3Aa%3Ab:c"),
        ("slack", "a", "b:c", "slack%3Aa:b%3Ac"),
    ],
)
def test_bot_owner_id_formatting_and_context_parity(
    platform: BotPlatform,
    workspace_id: str,
    user_id: str,
    expected_owner: str,
) -> None:
    """Owner key formatting percent-encodes colons and matches BotRouter.build_context."""
    formatted = format_bot_owner_id(platform, workspace_id, user_id)
    assert formatted == expected_owner

    runtime = AgentRuntime(agent=Agent(name="Helper"), model_provider=DummyMockModel([]))
    router = BotRouter(runtime)
    ctx = router.build_context(
        platform=platform,
        workspace_id=workspace_id,
        user_id=user_id,
        channel_id="C1",
    )
    assert ctx.identity.owner_key() == formatted
    assert ctx.identity.auth_scheme == "connection"


def test_bot_owner_id_prevents_colon_collisions() -> None:
    """Embedded colons in workspace_id and user_id never collide into the same owner key."""
    left = format_bot_owner_id("slack", "team:part", "user")
    right = format_bot_owner_id("slack", "team", "part:user")
    assert left != right


@pytest.mark.parametrize(
    ("channel_id", "thread_id", "expected_session"),
    [
        ("C100", None, "C100"),
        ("C100", "", "C100"),
        ("C100", "   ", "C100"),
        ("C100", "1700000000.000100", "C100:1700000000.000100"),
        ("spaces/AAA", "spaces/AAA/threads/TTT", "spaces/AAA:spaces/AAA/threads/TTT"),
    ],
)
def test_bot_session_id_formatting(
    channel_id: str,
    thread_id: str | None,
    expected_session: str,
) -> None:
    """Session keys isolate threads under their channel or space."""
    assert format_bot_session_id(channel_id, thread_id) == expected_session


@pytest.mark.parametrize(
    ("fn_kind", "bad_arg"),
    [
        ("owner_user", ""),
        ("owner_user", "   "),
        ("session_channel", ""),
        ("session_channel", "  \t "),
    ],
)
def test_bot_key_formatters_reject_blank_identifiers(fn_kind: str, bad_arg: str) -> None:
    """Blank user_id or channel_id inputs raise ValueError."""
    if fn_kind == "owner_user":
        with pytest.raises(ValueError, match="user_id"):
            format_bot_owner_id("slack", "T1", bad_arg)
    else:
        with pytest.raises(ValueError, match="channel_id"):
            format_bot_session_id(bad_arg)


@pytest.mark.parametrize(
    ("factory", "err_match"),
    [
        (lambda: BotActionButton(action_id="  ", label="Approve", value="1"), "action_id"),
        (lambda: BotActionButton(action_id="ok", label=" ", value="1"), "label"),
        (lambda: BotConfig(platform="slack", webhook_path="slack/events"), "webhook_path"),
        (lambda: BotConfig(platform="slack", webhook_path="/bots/slack", request_timeout_s=0.0), "request_timeout_s"),
        (lambda: BotConfig(platform="slack", webhook_path="/bots/slack", request_timeout_s=float("nan")), "finite"),
        (lambda: BotConfig(platform="slack", webhook_path="/bots/slack", max_body_bytes=0), "max_body_bytes"),
    ],
)
def test_bot_scalar_structs_validate_fields(factory: Any, err_match: str) -> None:
    """BotActionButton and BotConfig enforce non-blank labels, leading slash paths, and positive bounds."""
    with pytest.raises(ValueError, match=err_match):
        factory()


def test_bot_error_and_gc_discipline() -> None:
    """BotError stores status_code and platform, while only scalar structs disable GC."""
    err = BotError("bad signature", status_code=401, platform="slack")
    assert err.status_code == 401
    assert err.platform == "slack"

    button = BotActionButton(action_id="act:1", label="OK", value="v")
    config = BotConfig(platform="discord", webhook_path="/agent/bots/discord")
    status = BotVerificationStatus(
        platform="gchat",
        webhook_path="/agent/bots/gchat",
        auth_mode="jwks-bearer",
        ok=True,
    )
    assert gc.is_tracked(button) is False
    assert gc.is_tracked(config) is False
    assert gc.is_tracked(status) is False

    msg = BotMessage(platform="slack", workspace_id="T1", channel_id="C1", user_id="U1", text="hi")
    interaction = BotInteraction(
        platform="slack",
        workspace_id="T1",
        channel_id="C1",
        user_id="U1",
        action_id="act:1",
    )
    response = BotResponse(text="done", actions=(button,))
    webhook = BotWebhookResponse()
    assert gc.is_tracked(msg) is True
    assert gc.is_tracked(interaction) is True
    assert gc.is_tracked(response) is True
    assert gc.is_tracked(webhook) is True


@pytest.mark.parametrize(
    ("kind", "target_id", "extra"),
    [
        ("confirmation_approve", "tok-abc", ""),
        ("confirmation_approve", "tok:with:colons/and/slashes", ""),
        ("confirmation_reject", "tok:reject:1", ""),
        ("workflow_resume", "run_1", "ask"),
        ("workflow_resume", "run:with:colon", "intr:with:colon"),
    ],
)
def test_hitl_action_id_round_trip(kind: BotActionKind, target_id: str, extra: str) -> None:
    """HITL action IDs round-trip cleanly with percent-encoding for colons and stay compact."""
    encoded = encode_hitl_action_id(kind, target_id, extra)
    assert len(encoded) <= 100
    parsed = parse_hitl_action_id(encoded)
    assert parsed == (kind, target_id, extra)


@pytest.mark.parametrize(
    "malformed",
    [
        "",
        "vtb",
        "vtb:confirm",
        "vtb:confirm:approve",
        "vtb:confirm:approve:",
        "vtb:confirm:approve:%20",
        "vtb:confirm:unknown:tok",
        "vtb:confirm:approve:tok:extra",
        "vtb:workflow:resume",
        "vtb:workflow:resume:run_only",
        "vtb:workflow:resume:run_only:",
        "vtb:workflow:resume::intr_only",
        "vtb:workflow:resume:run:intr:extra",
        "other:confirm:approve:tok",
    ],
)
def test_hitl_action_id_rejects_malformed_inputs(malformed: str) -> None:
    """Malformed HITL action ID strings parse to None."""
    assert parse_hitl_action_id(malformed) is None


@pytest.mark.anyio
async def test_router_isolates_owners_and_threads_with_buffered_session_flush() -> None:
    """BotRouter separates histories by owner and thread and flushes BufferedSessionStore per turn."""
    backing = MemorySessionStore()
    buffered = BufferedSessionStore(backing)
    seen_histories: list[tuple[str, int]] = []

    class HistoryRecordingModel:
        async def stream_chat(
            self,
            messages: Any,
            tools: Any,
            system_instruction: str = "",
            *,
            context: AgentContext | None = None,
        ) -> Any:
            _ = tools, system_instruction, context
            seen_histories.append((str(messages[-1].content), len(messages)))
            yield ModelDelta(event_type="delta", text=f"echo:{messages[-1].content}")

    runtime = AgentRuntime(agent=Agent(name="Echo"), model_provider=HistoryRecordingModel())
    router = BotRouter(runtime, session_store=buffered)

    resp_a1 = await router.handle_message(
        BotMessage(platform="slack", workspace_id="T1", channel_id="C1", user_id="U_A", thread_id="th1", text="a1")
    )
    resp_b1 = await router.handle_message(
        BotMessage(platform="slack", workspace_id="T1", channel_id="C1", user_id="U_B", thread_id="th1", text="b1")
    )
    resp_a2_other_thread = await router.handle_message(
        BotMessage(platform="slack", workspace_id="T1", channel_id="C1", user_id="U_A", thread_id="th2", text="a2-th2")
    )
    resp_a2_same_thread = await router.handle_message(
        BotMessage(platform="slack", workspace_id="T1", channel_id="C1", user_id="U_A", thread_id="th1", text="a2-th1")
    )

    assert resp_a1.text == "echo:a1"
    assert resp_b1.text == "echo:b1"
    assert resp_a2_other_thread.text == "echo:a2-th2"
    assert resp_a2_same_thread.text == "echo:a2-th1"
    assert seen_histories == [("a1", 1), ("b1", 1), ("a2-th2", 1), ("a2-th1", 3)]

    owner_a = format_bot_owner_id("slack", "T1", "U_A")
    owner_b = format_bot_owner_id("slack", "T1", "U_B")
    stored_a_th1 = await backing.load(owner_a, "C1:th1")
    stored_a_th2 = await backing.load(owner_a, "C1:th2")
    stored_b_th1 = await backing.load(owner_b, "C1:th1")
    assert stored_a_th1 is not None and [str(m.content) for m in stored_a_th1] == [
        "a1",
        "echo:a1",
        "a2-th1",
        "echo:a2-th1",
    ]
    assert stored_a_th2 is not None and [str(m.content) for m in stored_a_th2] == ["a2-th2", "echo:a2-th2"]
    assert stored_b_th1 is not None and [str(m.content) for m in stored_b_th1] == ["b1", "echo:b1"]

    await router.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize("decision", ["confirmation_approve", "confirmation_reject"])
async def test_router_confirmation_approve_reject_and_cross_owner_denial(decision: BotActionKind) -> None:
    """Cross-owner clicks are denied ephemally; owner approve executes tool and owner reject cancels."""
    executed: list[str] = []

    async def deploy(target: str) -> str:
        executed.append(target)
        return f"deployed:{target}"

    model = DummyMockModel(
        [
            ModelDelta(event_type="tool_call", tool_name="deploy", call_id="c1", arguments={"target": "prod"}),
            ModelDelta(event_type="delta", text="Deploy finished."),
        ]
    )
    gate = AsyncConfirmationGate()
    runtime = AgentRuntime(
        agent=Agent(
            name="Ops", tools=(Tool(deploy, name="deploy", description="Deploy target", requires_confirmation=True),)
        ),
        model_provider=model,
        confirmation_gate=gate,
    )
    router = BotRouter(runtime, session_store=MemorySessionStore())

    paused = await router.handle_message(
        BotMessage(
            platform="slack", workspace_id="T1", channel_id="C1", user_id="U_ALICE", thread_id="th1", text="deploy"
        )
    )
    assert paused.confirmation_token is not None
    assert len(paused.actions) == 2
    assert executed == []

    wrong_action_id = encode_hitl_action_id(decision, paused.confirmation_token)
    wrong_owner_reply = await router.handle_interaction(
        BotInteraction(
            platform="slack",
            workspace_id="T1",
            channel_id="C1",
            user_id="U_BOB",
            thread_id="th1",
            action_id=wrong_action_id,
        )
    )
    assert wrong_owner_reply.ephemeral is True
    assert wrong_owner_reply.metadata["status"] == "denied"
    assert executed == []
    ticket_after_bob = await gate.get_ticket(paused.confirmation_token)
    assert ticket_after_bob is not None and ticket_after_bob.status == "pending"

    owner_reply = await router.handle_interaction(
        BotInteraction(
            platform="slack",
            workspace_id="T1",
            channel_id="C1",
            user_id="U_ALICE",
            thread_id="th1",
            action_id=wrong_action_id,
            reason="Not ready" if decision == "confirmation_reject" else None,
        )
    )
    assert owner_reply.replace_original is True
    assert owner_reply.ephemeral is False
    if decision == "confirmation_approve":
        assert executed == ["prod"]
        assert owner_reply.text == "Deploy finished."
        assert owner_reply.metadata["status"] == "completed"
    else:
        assert executed == []
        assert owner_reply.metadata["status"] == "rejected"
        rejected_ticket = await gate.get_ticket(paused.confirmation_token)
        assert rejected_ticket is not None and rejected_ticket.status == "rejected"


@pytest.mark.anyio
async def test_router_double_delivery_idempotency_across_separate_routers() -> None:
    """Delivering an approval twice across two routers sharing ticket and session stores executes once."""
    executed: list[str] = []

    async def delete_record(record_id: str) -> str:
        executed.append(record_id)
        return f"deleted:{record_id}"

    shared_cache = SyncCacheStore("memory://")
    shared_sessions = MemorySessionStore()
    gate_one = AsyncConfirmationGate(store=CacheConfirmationStore(shared_cache))
    gate_two = AsyncConfirmationGate(store=CacheConfirmationStore(shared_cache))

    tool_def = Tool(
        delete_record,
        name="delete_record",
        description="Delete record",
        requires_confirmation=True,
    )
    runtime_one = AgentRuntime(
        agent=Agent(name="Ops", tools=(tool_def,)),
        model_provider=DummyMockModel(
            [
                ModelDelta(
                    event_type="tool_call",
                    tool_name="delete_record",
                    call_id="del-1",
                    arguments={"record_id": "rec-9"},
                ),
                ModelDelta(event_type="delta", text="Record deleted."),
            ]
        ),
        confirmation_gate=gate_one,
    )
    runtime_two = AgentRuntime(
        agent=Agent(name="Ops", tools=(tool_def,)),
        model_provider=DummyMockModel([ModelDelta(event_type="delta", text="Duplicate should never run.")]),
        confirmation_gate=gate_two,
    )
    router_one = BotRouter(runtime_one, session_store=shared_sessions)
    router_two = BotRouter(runtime_two, session_store=shared_sessions)

    paused = await router_one.handle_message(
        BotMessage(platform="discord", workspace_id="G1", channel_id="CH1", user_id="ALICE", text="delete rec-9")
    )
    assert paused.confirmation_token is not None
    approve_id = encode_hitl_action_id("confirmation_approve", paused.confirmation_token)

    first_delivery = await router_one.handle_interaction(
        BotInteraction(
            platform="discord",
            workspace_id="G1",
            channel_id="CH1",
            user_id="ALICE",
            action_id=approve_id,
        )
    )
    second_delivery = await router_two.handle_interaction(
        BotInteraction(
            platform="discord",
            workspace_id="G1",
            channel_id="CH1",
            user_id="ALICE",
            action_id=approve_id,
        )
    )
    other_owner_delivery = await router_two.handle_interaction(
        BotInteraction(
            platform="discord",
            workspace_id="G1",
            channel_id="CH1",
            user_id="MALLORY",
            action_id=approve_id,
        )
    )

    assert first_delivery.replace_original is True
    assert first_delivery.text == "Record deleted."
    assert second_delivery.ephemeral is True
    assert second_delivery.metadata["status"] == "denied"
    assert other_owner_delivery.ephemeral is True
    assert other_owner_delivery.metadata["status"] == "denied"
    assert "Record deleted" not in other_owner_delivery.text
    assert executed == ["rec-9"]

    owner_alice = format_bot_owner_id("discord", "G1", "ALICE")
    history = await shared_sessions.load(owner_alice, "CH1")
    assert history is not None
    assert [msg.role for msg in history] == ["user", "assistant", "tool", "assistant"]


@pytest.mark.anyio
async def test_router_confirmation_expiry_denies_approval() -> None:
    """Approvals arriving after ticket TTL expiration are denied without executing the tool."""
    now = [1000.0]
    executed: list[str] = []

    async def purge() -> str:
        executed.append("purged")
        return "done"

    gate = AsyncConfirmationGate(
        ttl_seconds=30.0, clock=lambda: now[0], store=CacheConfirmationStore(SyncCacheStore("memory://"))
    )
    runtime = AgentRuntime(
        agent=Agent(name="Ops", tools=(Tool(purge, name="purge", description="Purge", requires_confirmation=True),)),
        model_provider=DummyMockModel(
            [
                ModelDelta(event_type="tool_call", tool_name="purge", call_id="p1"),
                ModelDelta(event_type="delta", text="Purged."),
            ]
        ),
        confirmation_gate=gate,
    )
    router = BotRouter(runtime, session_store=MemorySessionStore())
    paused = await router.handle_message(
        BotMessage(platform="slack", workspace_id="T1", channel_id="C1", user_id="ALICE", text="purge")
    )
    assert paused.confirmation_token is not None

    now[0] = 1031.0
    expired_reply = await router.handle_interaction(
        BotInteraction(
            platform="slack",
            workspace_id="T1",
            channel_id="C1",
            user_id="ALICE",
            action_id=encode_hitl_action_id("confirmation_approve", paused.confirmation_token),
        )
    )
    assert expired_reply.ephemeral is True
    assert expired_reply.metadata["status"] == "denied"
    assert executed == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    "case_kind", ["valid_form", "invalid_schema", "missing_engine", "stale_completed", "stale_missing"]
)
async def test_router_workflow_request_input_resume_and_stale_submissions(case_kind: str) -> None:
    """BotRouter resumes RequestInput workflows, validates schemas, and never starts fresh runs on stale events."""
    finalize_runs: list[str] = []

    @node
    async def ask(ctx: WorkflowContext) -> RequestInput:
        _ = ctx
        return RequestInput(interrupt_id="ask", message="Provide decision", response_schema=_ApprovalForm)

    @node
    async def finalize(ctx: WorkflowContext, reply: Mapping[str, Any]) -> str:
        _ = ctx
        result = f"{reply['decision']}:{reply['note']}"
        finalize_runs.append(result)
        return result

    wf = Workflow("approval_wf", (Edge(source=ask, target=finalize),))
    store = MemoryWorkflowCheckpointStore()
    engine = WorkflowEngine(store=store, workflows=(wf,))
    runtime = AgentRuntime(agent=Agent(name="Ops"), model_provider=DummyMockModel([]))
    router = BotRouter(runtime, workflow_engine=None if case_kind == "missing_engine" else engine)

    context = router.build_context(
        platform="gchat",
        workspace_id="spaces/A",
        user_id="users/1",
        channel_id="spaces/A",
        thread_id="spaces/A/threads/T1",
    )
    paused = await engine.run(wf, run_id="run-1", context=context)
    assert paused.status == "paused"
    prompt_resp = build_request_input_response(
        "run-1",
        paused.pending_interrupts["ask"],
        thread_id="spaces/A/threads/T1",
    )
    assert prompt_resp.workflow_run_id == "run-1"
    assert prompt_resp.interrupt_id == "ask"
    assert prompt_resp.interrupt_schema is not None

    action_id = encode_hitl_action_id("workflow_resume", "run-1", "ask")
    if case_kind == "missing_engine":
        resp = await router.handle_interaction(
            BotInteraction(
                platform="gchat",
                workspace_id="spaces/A",
                channel_id="spaces/A",
                thread_id="spaces/A/threads/T1",
                user_id="users/1",
                action_id=action_id,
                form_values={"decision": "approve", "note": "ok"},
            )
        )
        assert resp.ephemeral is True
        assert resp.metadata["status"] == "error"
        assert finalize_runs == []
        return

    if case_kind == "invalid_schema":
        resp = await router.handle_interaction(
            BotInteraction(
                platform="gchat",
                workspace_id="spaces/A",
                channel_id="spaces/A",
                thread_id="spaces/A/threads/T1",
                user_id="users/1",
                action_id=action_id,
                form_values={"unexpected": 123},
            )
        )
        assert resp.ephemeral is True
        assert resp.metadata["status"] == "error"
        assert finalize_runs == []
        return

    if case_kind == "stale_missing":
        resp = await router.handle_interaction(
            BotInteraction(
                platform="gchat",
                workspace_id="spaces/A",
                channel_id="spaces/A",
                thread_id="spaces/A/threads/T1",
                user_id="users/1",
                action_id=encode_hitl_action_id("workflow_resume", "run-nonexistent", "ask"),
                form_values={"decision": "approve", "note": "late"},
            )
        )
        assert resp.ephemeral is True
        assert resp.metadata["status"] == "error"
        assert finalize_runs == []
        return

    completed_resp = await router.handle_interaction(
        BotInteraction(
            platform="gchat",
            workspace_id="spaces/A",
            channel_id="spaces/A",
            thread_id="spaces/A/threads/T1",
            user_id="users/1",
            action_id=action_id,
            form_values={"decision": "approve", "note": "lgtm"},
        )
    )
    assert completed_resp.replace_original is True
    assert completed_resp.text == "approve:lgtm"
    assert completed_resp.metadata["status"] == "completed"
    assert finalize_runs == ["approve:lgtm"]

    if case_kind == "stale_completed":
        stale_resp = await router.handle_interaction(
            BotInteraction(
                platform="gchat",
                workspace_id="spaces/A",
                channel_id="spaces/A",
                thread_id="spaces/A/threads/T1",
                user_id="users/1",
                action_id=action_id,
                form_values={"decision": "approve", "note": "duplicate"},
            )
        )
        assert stale_resp.metadata["status"] == "completed"
        assert finalize_runs == ["approve:lgtm"]


@pytest.mark.anyio
async def test_router_custom_interaction_handler_and_fallback() -> None:
    """Custom interactions invoke interaction_handler when configured or delegate to handle_message."""
    captured: list[tuple[str, str | None]] = []

    async def custom_handler(interaction: BotInteraction, context: AgentContext) -> BotResponse:
        captured.append((interaction.action_id, context.identity.owner_key()))
        return BotResponse(text=f"handled:{interaction.action_id}", thread_id=interaction.thread_id, ephemeral=True)

    runtime = AgentRuntime(
        agent=Agent(name="Helper"),
        model_provider=DummyMockModel([ModelDelta(event_type="delta", text="fallback-reply")]),
    )
    router_with_handler = BotRouter(runtime, interaction_handler=custom_handler)
    custom_reply = await router_with_handler.handle_interaction(
        BotInteraction(
            platform="slack",
            workspace_id="T1",
            channel_id="C1",
            user_id="U1",
            action_id="custom:ping",
            value="ping-val",
        )
    )
    assert custom_reply.text == "handled:custom:ping"
    assert custom_reply.ephemeral is True
    assert captured == [("custom:ping", "slack%3AT1:U1")]

    router_fallback = BotRouter(runtime)
    fallback_reply = await router_fallback.handle_interaction(
        BotInteraction(
            platform="slack",
            workspace_id="T1",
            channel_id="C1",
            user_id="U1",
            action_id="custom:ping",
            value="hello-from-button",
        )
    )
    assert fallback_reply.text == "fallback-reply"


@pytest.mark.anyio
async def test_router_confirmation_approve_verifies_session_pending_before_mutating_gate() -> None:
    """BotRouter refuses confirmation approval and leaves the gate unapproved when session lacks matching token."""
    gate = AsyncConfirmationGate()
    ticket = await gate.request_confirmation(
        call_id="c-1",
        tool_name="delete_db",
        arguments={"table": "users"},
        owner_id="slack%3AT1:U1",
        session_id="bot:slack:T1:C1",
    )
    runtime = AgentRuntime(
        agent=Agent(name="Helper"),
        model_provider=DummyMockModel([]),
        confirmation_gate=gate,
    )
    router = BotRouter(runtime, session_store=MemorySessionStore())
    resp = await router.handle_interaction(
        BotInteraction(
            platform="slack",
            workspace_id="T1",
            channel_id="C1",
            user_id="U1",
            action_id=encode_hitl_action_id("confirmation_approve", ticket.token),
        )
    )
    assert resp.ephemeral is True
    assert resp.metadata["status"] == "denied"
    assert "no longer pending" in resp.text.lower()
    assert await gate.is_approved(ticket.token) is False
