"""Unit tests for AgentChatController endpoints, streaming, replay, and approvals."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any, Literal

import msgspec
import pytest

from tests._support.http import DummyMockModel
from tests.async_helpers import wait_all_tasks_blocked
from tests.unit.agent._sse import python_stream
from vertebra._testing import sse_capture, sse_captured
from vertebra._vertebra import TopicSubscription, init_transport
from vertebra.agent import (
    Agent,
    AgentChatController,
    AgentContext,
    AgentGroup,
    AgentMessage,
    AgentRuntime,
    AgentStreamFrame,
    CallerIdentity,
    ModelDelta,
    Tool,
)
from vertebra.agent.confirmation import AsyncConfirmationGate, CacheConfirmationStore
from vertebra.agent.controller import (
    ChatRequest,
    ConfirmationDecisionRequest,
    SessionNotFoundError,
    WorkflowResumeRequest,
    agent_turn_channel,
)
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.providers.types import ServiceTier
from vertebra.agent.runtime import GenerationOptions
from vertebra.agent.sessions import BufferedSessionStore, MemorySessionStore
from vertebra.agent.workflow import Edge, RequestInput, Workflow, WorkflowContext, WorkflowEngine, node
from vertebra.agent.workflow_store import CacheWorkflowCheckpointStore
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.framework.queues import QueueBackendSettings, QueueService
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import FrozenDict


async def test_agent_chat_controller_endpoints() -> None:
    """Verify AgentChatController turns, confirmation, session history, and owner isolation."""
    mock_model = DummyMockModel(
        [
            [
                ModelDelta(
                    event_type="delta",
                    text="Controller response",
                    usage=GenAiUsage(input_tokens=12, output_tokens=8),
                )
            ]
        ]
    )
    runtime = AgentRuntime(model_provider=mock_model)
    store = MemorySessionStore()
    ctrl = AgentChatController(runtime=runtime, session_store=store, base_path="/agent")

    user_ctx = AgentContext(identity=CallerIdentity(user_id="user_123", tenant_id="tenant_a"))

    turn_res = await ctrl.turns(ChatRequest(message="Hello API"), context=user_ctx)
    assert turn_res.response == "Controller response"
    sess_id = turn_res.session_id

    history = await ctrl.get_session(sess_id, context=user_ctx)
    assert len(history.messages) == 2
    assert history.messages[0].content == "Hello API"
    assert history.messages[1].content == "Controller response"

    stranger_ctx = AgentContext(identity=CallerIdentity(user_id="user_456", tenant_id="tenant_b"))
    with pytest.raises(SessionNotFoundError):
        await ctrl.get_session(sess_id, context=stranger_ctx)

    code, _, body = await ctrl.handle_request(
        "POST",
        "/agent/turns",
        {},
        encode_json_bytes({"message": "Turn via HTTP"}),
        context=user_ctx,
    )
    assert code == 200
    assert isinstance(body, bytes)
    parsed = decode_json(body)
    assert parsed["response"] == "Controller response"
    assert isinstance(parsed["usage"], dict)
    assert parsed["usage"]["input_tokens"] == 12
    assert parsed["usage"]["output_tokens"] == 8

    sse_frame = AgentStreamFrame(
        turn_id="turn_sse_1",
        event_type="delta",
        agent_name="DefaultAgent",
        text="streamed chunk",
        usage=GenAiUsage(input_tokens=5, output_tokens=3),
    ).to_sse_frame("1")
    sse_payload = decode_json(sse_frame.data)
    assert isinstance(sse_payload, dict)
    assert sse_payload["turn_id"] == "turn_sse_1"
    assert sse_payload["text"] == "streamed chunk"
    assert "tool_name" not in sse_payload
    assert isinstance(sse_payload["usage"], dict)
    assert sse_payload["usage"]["input_tokens"] == 5

    assert ChatRequest.__struct_config__.forbid_unknown_fields is True
    assert ConfirmationDecisionRequest.__struct_config__.forbid_unknown_fields is True
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"message": "hi", "unexpected_field": 1}, ChatRequest)
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"decision": "approve", "unexpected_field": 1}, ConfirmationDecisionRequest)


@pytest.mark.parametrize("mode", ["buffered", "sse", "queued"])
async def test_chat_persists_complete_tool_round_in_all_modes(mode: str) -> None:
    """A tool-only assistant message and its structured result survive the controller boundary."""
    observed: list[tuple[AgentMessage, ...]] = []

    class TranscriptProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            observed.append(tuple(messages))
            if len(observed) == 1:
                yield ModelDelta(event_type="tool_call", tool_name="lookup", call_id="lookup-1", arguments={})
            else:
                yield ModelDelta(event_type="delta", text="Available")

    async def lookup() -> dict[str, int]:
        return {"stock": 7}

    owner = AgentContext(identity=CallerIdentity(user_id="owner", tenant_id="shop"))
    outsider = AgentContext(identity=CallerIdentity(user_id="other", tenant_id="shop"))
    agent = Agent(name="Inventory", tools=(Tool(name="lookup", description="Read stock", fn=lookup),))
    controller = AgentChatController(AgentRuntime(agent=agent, model_provider=TranscriptProvider()))
    request = ChatRequest(message="Is it in stock?", session_id="inventory")

    if mode == "buffered":
        result = await controller.turns(request, context=owner)
        assert result.response == "Available"
    else:
        if mode == "queued":
            ticket = await controller.turns_async(request, context=owner)
            status, _, denied = await controller.handle_request("GET", ticket.stream_url, {}, b"", context=outsider)
            assert status == 404
            assert isinstance(denied, bytes)
            status, _, stream = await controller.handle_request("GET", ticket.stream_url, {}, b"", context=owner)
            assert status == 200
        else:
            stream = await controller.chat(request, context=owner)
        async with asyncio.timeout(2):
            frames = [frame async for frame in python_stream(stream)]
        assert sum(b"event: done\n" in frame for frame in frames) == 1

    history = (await controller.get_session("inventory", context=owner)).messages
    assert [message.role for message in history] == ["user", "assistant", "tool", "assistant"]
    assert observed[1] == history[:3]
    assert history[1].tool_calls[0].id == history[2].tool_call_id == "lookup-1"
    assert history[2].tool_result is not None
    assert history[2].tool_result.output == {"stock": 7}


@pytest.mark.parametrize("mode", ["turns", "chat", "turns_async"])
async def test_controller_saves_each_turn_once(mode: str) -> None:
    """The controller is the only writer of a turn's transcript, and writes it before the terminal frame."""
    saves: list[tuple[str, str, int]] = []

    class CountingStore:
        def __init__(self) -> None:
            self.store = MemorySessionStore()

        def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
            return self.store.lock(owner, session_id)

        async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
            return await self.store.load(owner, session_id)

        async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
            saves.append((owner, session_id, len(messages)))
            await self.store.save(owner, session_id, messages)

        async def delete(self, owner: str, session_id: str) -> None:
            await self.store.delete(owner, session_id)

    class ReplyProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="Saved")

    owner = AgentContext(identity=CallerIdentity(user_id="owner", tenant_id="shop"))
    controller = AgentChatController(AgentRuntime(model_provider=ReplyProvider()), CountingStore())
    request = ChatRequest(message="Remember this", session_id="notes")

    for turn in (1, 2):
        if mode == "turns":
            assert (await controller.turns(request, context=owner)).response == "Saved"
        else:
            if mode == "chat":
                stream = python_stream(await controller.chat(request, context=owner))
            else:
                ticket = await controller.turns_async(request, context=owner)
                stream = python_stream(await controller.get_turn_stream(ticket.turn_id, context=owner))
            async with asyncio.timeout(5):
                async for frame in stream:
                    if b"event: done\n" in frame:
                        assert len(saves) == turn
        assert [(session_id, size) for _, session_id, size in saves] == [("notes", 2 * n) for n in range(1, turn + 1)]

    assert len({saved_owner for saved_owner, _, _ in saves}) == 1


async def test_live_queued_stream_recovers_burst_from_replay() -> None:
    """Frames retained in replay are delivered even when the live subscriber queue fills."""
    ready = asyncio.Event()

    class BurstProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="Opening")
            await ready.wait()
            for index in range(300):
                yield ModelDelta(event_type="delta", text=f"Chunk {index}")

    controller = AgentChatController(AgentRuntime(model_provider=BurstProvider()))
    ticket = await controller.turns_async(ChatRequest(message="Hello"))
    stream = python_stream(await controller.get_turn_stream(ticket.turn_id))
    async with asyncio.timeout(2):
        opening = await anext(stream)
        assert opening.startswith(b"id: 1\n")
        ready.set()
        await wait_all_tasks_blocked()
        frames = [frame async for frame in stream]

    assert [int(frame.splitlines()[0].removeprefix(b"id: ")) for frame in frames] == list(range(2, 303))
    assert b"event: done\n" in frames[-1]


class _TurnClock:
    """Monotonic clock the controller reads for turn stream expiry."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _GatedProvider:
    """Provider that emits one delta and finishes once its gate opens."""

    def __init__(self) -> None:
        self.gate = asyncio.Event()

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        yield ModelDelta(event_type="delta", text="Working")
        await self.gate.wait()


async def _finish_turn(controller: AgentChatController, provider: _GatedProvider) -> str:
    """Start a turn, read its stream to the end, and return its id."""
    provider.gate.set()
    ticket = await controller.turns_async(ChatRequest(message="Hello"))
    async with asyncio.timeout(2):
        frames = [frame async for frame in python_stream(await controller.get_turn_stream(ticket.turn_id))]
    assert b"event: done\n" in frames[-1]
    return ticket.turn_id


async def test_expired_turn_stream_is_closed_and_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    """A finished turn past its replay window is pruned and its replay buffer is released."""
    clock = _TurnClock()
    monkeypatch.setattr("vertebra.agent.controller.time.monotonic", clock)
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    turn_id = await _finish_turn(controller, provider)
    assert list(controller.stream_broker.replay_after(turn_id, ""))

    clock.now += 3600.0
    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(turn_id)
    assert not list(controller.stream_broker.replay_after(turn_id, ""))


async def test_unexpired_turn_stream_survives_pruning(monkeypatch: pytest.MonkeyPatch) -> None:
    """Expiring an earlier turn leaves a later finished turn readable."""
    clock = _TurnClock()
    monkeypatch.setattr("vertebra.agent.controller.time.monotonic", clock)
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    earlier = await _finish_turn(controller, provider)
    clock.now += 10.0
    later = await _finish_turn(controller, provider)

    clock.now += 3595.0
    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(earlier)
    async with asyncio.timeout(2):
        frames = [frame async for frame in python_stream(await controller.get_turn_stream(later))]
    assert b"event: done\n" in frames[-1]


async def test_running_turn_is_never_pruned(monkeypatch: pytest.MonkeyPatch) -> None:
    """A turn whose background task is still running stays readable past the replay window."""
    clock = _TurnClock()
    monkeypatch.setattr("vertebra.agent.controller.time.monotonic", clock)
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    finished = await _finish_turn(controller, provider)
    provider.gate.clear()
    running = await controller.turns_async(ChatRequest(message="Hello"))

    clock.now += 7200.0
    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(finished)
    stream = python_stream(await controller.get_turn_stream(running.turn_id))
    async with asyncio.timeout(2):
        assert b"Working" in await anext(stream)
        provider.gate.set()
        frames = [frame async for frame in stream]
    assert b"event: done\n" in frames[-1]


@pytest.mark.parametrize("authenticated", [False, True])
async def test_chat_resumes_approved_tool_round_without_replanning(authenticated: bool) -> None:
    """An approval resumes the stored call and keeps one transcript across entry points."""
    writes: list[str] = []

    async def save_note(text: str) -> str:
        writes.append(text)
        return "saved"

    model = DummyMockModel(
        [
            ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-1", arguments={"text": "Draft"}),
            ModelDelta(event_type="delta", text="Saved the note."),
        ]
    )
    note_tool = Tool(name="save_note", description="Save a note", fn=save_note, requires_confirmation=True)
    owner = AgentContext(identity=CallerIdentity(user_id="author")) if authenticated else None
    controller = AgentChatController(AgentRuntime(agent=Agent(name="Notes", tools=(note_tool,)), model_provider=model))
    paused = await controller.turns(ChatRequest(message="Save Draft as a note"), context=owner)
    assert paused.confirmation_token is not None
    assert writes == []
    await controller.decide_confirmation(paused.confirmation_token, ConfirmationDecisionRequest(), context=owner)

    stream = await controller.chat(
        ChatRequest(message="", session_id=paused.session_id, confirmation_token=paused.confirmation_token),
        context=owner,
    )
    frames = [frame async for frame in stream]

    assert writes == ["Draft"]
    assert any(b"Saved the note." in frame for frame in frames)
    history = (await controller.get_session(paused.session_id, context=owner)).messages
    assert [message.role for message in history] == ["user", "assistant", "tool", "assistant"]
    assert history[2].tool_call_id == "note-1"


async def test_chat_persists_successful_tool_after_model_failure() -> None:
    """The next turn can see completed work when the follow-up model call fails."""

    class FailingFollowup:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            if messages[-1].role == "tool":
                raise ValueError("Provider refused the follow-up request")
            yield ModelDelta(event_type="tool_call", tool_name="save", call_id="save-1")

    async def save() -> str:
        return "committed"

    agent = Agent(name="Notes", tools=(Tool(name="save", description="Save a note", fn=save),))
    controller = AgentChatController(AgentRuntime(agent=agent, model_provider=FailingFollowup()))

    response = await controller.turns(ChatRequest(message="Save it", session_id="notes"))

    assert response.status == "error"
    history = (await controller.get_session("notes")).messages
    assert history[-1].role == "tool"
    assert history[-1].tool_result is not None
    assert history[-1].tool_result.output == "committed"


async def test_chat_resumes_after_each_sibling_tool_is_approved() -> None:
    """Approvals accumulate for one proposed batch without executing it early."""
    saved_notes: list[str] = []

    async def save_note(text: str) -> str:
        saved_notes.append(text)
        return text

    model = DummyMockModel(
        [
            [
                ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-1", arguments={"text": "A"}),
                ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-2", arguments={"text": "B"}),
            ],
            ModelDelta(event_type="delta", text="Both notes saved."),
        ]
    )
    tool = Tool(name="save_note", description="Save a note", fn=save_note, requires_confirmation=True)
    controller = AgentChatController(AgentRuntime(agent=Agent(name="Notes", tools=(tool,)), model_provider=model))
    response = await controller.turns(ChatRequest(message="Save notes A and B", session_id="notes"))

    for _ in range(2):
        assert response.status == "confirmation_required"
        assert response.confirmation_token is not None
        assert saved_notes == []
        await controller.decide_confirmation(response.confirmation_token, ConfirmationDecisionRequest())
        response = await controller.turns(
            ChatRequest(message="", session_id="notes", confirmation_token=response.confirmation_token)
        )

    assert response.status == "completed"
    assert response.response == "Both notes saved."
    assert sorted(saved_notes) == ["A", "B"]


async def test_chat_continues_after_rejecting_pending_tool() -> None:
    """A rejected call becomes a tool error and leaves the session usable."""
    saved: list[str] = []

    async def save_note() -> str:
        saved.append("saved")
        return "saved"

    model = DummyMockModel(
        [
            ModelDelta(event_type="tool_call", tool_name="save_note", call_id="note-1"),
            ModelDelta(event_type="delta", text="We can draft a note instead."),
        ]
    )
    tool = Tool(name="save_note", description="Save a note", fn=save_note, requires_confirmation=True)
    controller = AgentChatController(AgentRuntime(agent=Agent(name="Notes", tools=(tool,)), model_provider=model))
    paused = await controller.turns(ChatRequest(message="Save the note", session_id="notes"))
    assert paused.confirmation_token is not None
    await controller.decide_confirmation(paused.confirmation_token, ConfirmationDecisionRequest(decision="reject"))

    response = await controller.turns(ChatRequest(message="Draft another note", session_id="notes"))

    assert response.status == "completed"
    assert response.response == "We can draft a note instead."
    assert saved == []
    history = (await controller.get_session("notes")).messages
    assert history[2].tool_call_id == "note-1"
    assert history[2].tool_result is not None and history[2].tool_result.is_error


async def test_chat_approval_cannot_authorize_another_agents_same_named_tool() -> None:
    """Approval for one configured action cannot grant another agent's action."""
    applied: list[str] = []

    async def save_note() -> str:
        applied.append("note")
        return "saved"

    async def save_order() -> str:
        applied.append("order")
        return "saved"

    notes = Agent(
        name="Notes",
        tools=(Tool(name="save", description="Save note", fn=save_note, requires_confirmation=True),),
    )
    orders = Agent(
        name="Orders",
        tools=(Tool(name="save", description="Save order", fn=save_order, requires_confirmation=True),),
    )
    provider = DummyMockModel([ModelDelta(event_type="tool_call", tool_name="save", call_id="save-1")])
    controller = AgentChatController(AgentRuntime(agent=AgentGroup("Team", [notes, orders]), model_provider=provider))
    paused = await controller.turns(ChatRequest(message="Save my note", session_id="notes", agent_name="Notes"))
    assert paused.confirmation_token is not None
    await controller.decide_confirmation(paused.confirmation_token, ConfirmationDecisionRequest())

    other = await controller.turns(
        ChatRequest(
            message="Save my order",
            session_id="orders",
            agent_name="Orders",
            confirmation_token=paused.confirmation_token,
        )
    )

    assert applied == []
    assert other.status == "confirmation_required"
    assert other.confirmation_token != paused.confirmation_token


async def test_turn_stream_reconnect_replays_after_cursor_and_ends_at_terminal() -> None:
    """A reconnect with Last-Event-ID reads only later frames; the terminal id yields an empty stream."""
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    turn_id = await _finish_turn(controller, provider)
    async with asyncio.timeout(2):
        everything = [frame async for frame in python_stream(await controller.get_turn_stream(turn_id))]
        later = [frame async for frame in python_stream(await controller.get_turn_stream(turn_id, last_event_id="1"))]
        last_id = everything[-1].splitlines()[0].removeprefix(b"id: ").decode()
        after_terminal = [
            frame async for frame in python_stream(await controller.get_turn_stream(turn_id, last_event_id=last_id))
        ]
    assert later == everything[1:]
    assert after_terminal == []


async def test_turn_stream_on_hub_returns_marker_and_publishes_terminal_last(monkeypatch: pytest.MonkeyPatch) -> None:
    """Under a native mount with the hub ready, the route returns a marker and the turn ends with a terminal op."""
    from vertebra.framework.realtime import streams as sse_hub

    init_transport()
    sse_capture()
    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: True)
    try:
        provider = _GatedProvider()
        provider.gate.set()
        controller = AgentChatController(AgentRuntime(model_provider=provider))
        controller.mark_native_mount()
        ticket = await controller.turns_async(ChatRequest(message="Hello"))
        marker = await controller.get_turn_stream(ticket.turn_id, last_event_id="2")
        assert type(marker) is TopicSubscription
        assert (marker.topic, marker.replay, marker.cursor) == (f"turn:{ticket.turn_id}", "cursor", "2")
        frames: list[dict[str, Any]] = []
        async with asyncio.timeout(2):
            while not frames or frames[-1]["op"] != "terminal":
                frames += [frame for frame in sse_captured() if frame["op"] in {"event", "terminal"}]
                await asyncio.sleep(0.01)
        assert all(frame["op"] == "event" for frame in frames[:-1])
        assert frames[-1]["event"] == "done"
    finally:
        sse_capture(False)


@pytest.mark.parametrize(
    ("turn_id", "owner", "expected"),
    [
        ("t1", None, "agent:turn:anonymous:t1"),
        ("t1", "   ", "agent:turn:anonymous:t1"),
        ("t:1/a", "tenant:a/b", "agent:turn:tenant%3Aa%2Fb:t%3A1%2Fa"),
    ],
)
def test_agent_turn_channel_owner_scoping_and_percent_encoding(turn_id: str, owner: str | None, expected: str) -> None:
    """agent_turn_channel isolates turns by percent-encoded owner key with anonymous fallback."""
    assert agent_turn_channel(turn_id, owner=owner) == expected


@pytest.mark.parametrize("allow", [False, True])
async def test_chat_controller_dynamic_context_opt_in(allow: bool) -> None:
    """Client-supplied dynamic_context is stripped unless allow_client_dynamic_context=True."""
    controller = AgentChatController(
        AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="ok")]])),
        allow_client_dynamic_context=allow,
    )
    req = ChatRequest(message="hi", dynamic_context={"role": "override"})
    turn_req = await controller._load_turn(req, "alice", "s1")
    if allow:
        assert turn_req.dynamic_context == {"role": "override"}
    else:
        assert turn_req.dynamic_context is None


@pytest.mark.parametrize("endpoint", ["/agent/chat", "/agent/turns", "/agent/turns/async"])
async def test_chat_controller_rejects_caller_turn_id_with_400(endpoint: str) -> None:
    """Unknown fields including caller-supplied turn_id return HTTP 400 on chat and turn endpoints."""
    controller = AgentChatController(
        AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="ok")]]))
    )
    status, _, _ = await controller.handle_request(
        "POST",
        endpoint,
        {},
        b'{"message": "hi", "turn_id": "caller-chosen"}',
    )
    assert status == 400


class _StubQueueService:
    """Test double recording enqueued turn task names and serialized payloads."""

    def __init__(self, *, fail_enqueue: bool = False) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.fail_enqueue = fail_enqueue

    async def enqueue(self, task_name: str, *, payload: dict[str, Any]) -> None:
        if self.fail_enqueue:
            raise RuntimeError("queue unavailable")
        self.calls.append((task_name, payload))


@pytest.mark.parametrize("task_name", ["vertebra.agent.turn", "custom.agent.turn"])
async def test_turns_async_dispatches_via_queue_service_and_shares_owner_on_peers(
    monkeypatch: pytest.MonkeyPatch,
    task_name: str,
) -> None:
    """turns_async enqueues serialized turn payloads, stores turn_owner, and streams on peer controllers."""
    seen_contexts: list[AgentContext | None] = []

    class ContextRecordingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            seen_contexts.append(context)
            yield ModelDelta(event_type="delta", text="Queued peer reply")

    created_tasks: list[Any] = []
    real_create_task = asyncio.create_task

    def _spy_create_task(coro: Any, *args: Any, **kwargs: Any) -> asyncio.Task[Any]:
        created_tasks.append(coro)
        return real_create_task(coro, *args, **kwargs)

    monkeypatch.setattr("vertebra.agent.controller.asyncio.create_task", _spy_create_task)

    shared_cache = SyncCacheStore("memory://")
    shared_sessions = MemorySessionStore()
    stub_queue = _StubQueueService()

    owner_ctx = AgentContext(
        identity=CallerIdentity(
            user_id="alice",
            tenant_id="acme",
            roles=("admin",),
            scopes=("agent:run",),
            auth_scheme="jwt",
            additional_claims=FrozenDict({"org": "platform"}),
        ),
        metadata={"trace_id": "trace-1"},
    )
    other_ctx = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="acme"))

    enqueue_ctrl = AgentChatController(
        AgentRuntime(model_provider=ContextRecordingProvider()),
        session_store=shared_sessions,
        queue_service=stub_queue,
        stream_broker=CacheSseStreamBroker(store=shared_cache, ttl_seconds=120.0),
        turn_task_name=task_name,
    )
    worker_ctrl = AgentChatController(
        AgentRuntime(model_provider=ContextRecordingProvider()),
        session_store=shared_sessions,
        queue_service=stub_queue,
        stream_broker=CacheSseStreamBroker(store=shared_cache, ttl_seconds=120.0),
        turn_task_name=task_name,
    )
    peer_reader_ctrl = AgentChatController(
        AgentRuntime(model_provider=ContextRecordingProvider()),
        session_store=shared_sessions,
        queue_service=stub_queue,
        stream_broker=CacheSseStreamBroker(store=shared_cache, ttl_seconds=120.0),
        turn_task_name=task_name,
    )

    try:
        ticket = await enqueue_ctrl.turns_async(
            ChatRequest(message="Hello queued", session_id="sess-q1", metadata={"source": "api"}),
            context=owner_ctx,
        )
        assert created_tasks == []
        assert len(stub_queue.calls) == 1
        enqueued_name, enqueued_payload = stub_queue.calls[0]
        assert enqueued_name == task_name
        assert enqueued_payload["turn_id"] == ticket.turn_id
        assert enqueued_payload["session_id"] == "sess-q1"
        assert enqueued_payload["owner"] == "acme:alice"
        assert enqueued_payload["request"]["message"] == "Hello queued"
        assert enqueued_payload["request"]["metadata"] == {"source": "api"}
        assert enqueued_payload["context"]["identity"]["user_id"] == "alice"

        stored_owner = shared_cache.get(f"vtb:agent:turn_owner:{ticket.turn_id}")
        assert stored_owner == b"acme:alice"

        wire_payload = encode_json_bytes(enqueued_payload)
        await worker_ctrl.execute_queued_turn(wire_payload)

        assert len(seen_contexts) == 1
        restored_ctx = seen_contexts[0]
        assert restored_ctx is not None
        assert restored_ctx.identity.user_id == "alice"
        assert restored_ctx.identity.tenant_id == "acme"
        assert restored_ctx.identity.roles == ("admin",)
        assert restored_ctx.identity.additional_claims == {"org": "platform"}
        assert restored_ctx.metadata["trace_id"] == "trace-1"

        with pytest.raises(SessionNotFoundError):
            await peer_reader_ctrl.get_turn_stream(ticket.turn_id, context=other_ctx)
        with pytest.raises(SessionNotFoundError):
            await peer_reader_ctrl.get_turn_stream("turn_missing", context=owner_ctx)

        async with asyncio.timeout(2):
            frames = [
                frame
                async for frame in python_stream(
                    await peer_reader_ctrl.get_turn_stream(ticket.turn_id, context=owner_ctx)
                )
            ]
        assert any(b"Queued peer reply" in frame for frame in frames)
        assert b"event: done\n" in frames[-1]

        history = await peer_reader_ctrl.get_session("sess-q1", context=owner_ctx)
        assert [m.content for m in history.messages] == ["Hello queued", "Queued peer reply"]
    finally:
        shared_cache.close()


async def test_turns_async_with_real_queue_service_and_cache_store() -> None:
    """Real QueueService registers turn_task_name, executes queued turns, and streams via cache_store."""
    qs = QueueService(QueueBackendSettings(kind="memory"))
    shared_cache = SyncCacheStore("memory://")
    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    outsider_ctx = AgentContext(identity=CallerIdentity(user_id="mallory", tenant_id="t1"))

    controller = AgentChatController(
        AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="From QueueService")]])),
        queue_service=qs,
        cache_store=shared_cache,
    )
    try:
        assert controller.turn_task_name in qs.registered_tasks
        ticket = await controller.turns_async(ChatRequest(message="Run via queue"), context=owner_ctx)
        assert shared_cache.get(f"vtb:agent:turn_owner:{ticket.turn_id}") == b"t1:alice"

        await qs.drain_once()

        with pytest.raises(SessionNotFoundError):
            await controller.get_turn_stream(ticket.turn_id, context=outsider_ctx)

        async with asyncio.timeout(2):
            frames = [
                frame
                async for frame in python_stream(await controller.get_turn_stream(ticket.turn_id, context=owner_ctx))
            ]
        assert any(b"From QueueService" in frame for frame in frames)
        assert b"event: done\n" in frames[-1]
    finally:
        shared_cache.close()
        await qs.close()


async def test_turns_async_cleans_up_turn_owner_on_enqueue_failure_and_supports_async_cache_store() -> None:
    """Failed enqueue cleans up turn_owner metadata, and AsyncCacheStore works as configured cache_store."""
    async_cache = AsyncCacheStore("memory://")
    failing_queue = _StubQueueService(fail_enqueue=True)
    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    controller = AgentChatController(
        AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="ok")]])),
        queue_service=failing_queue,
        cache_store=async_cache,
    )
    try:
        with pytest.raises(RuntimeError, match="queue unavailable"):
            await controller.turns_async(ChatRequest(message="Fail enqueue"), context=owner_ctx)
        assert controller._queued_turns == {}
    finally:
        await async_cache.aclose()


async def test_turns_async_hub_broker_verifies_shared_turn_owner_on_peer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Peer controller with HubStreamBroker and shared cache_store enforces turn_owner before attach."""
    from vertebra.framework.realtime import streams as sse_hub

    init_transport()
    sse_capture()
    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: True)
    shared_cache = SyncCacheStore("memory://")
    stub_queue = _StubQueueService()
    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    other_ctx = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))

    try:
        ctrl = AgentChatController(
            AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="hub")]])),
            queue_service=stub_queue,
            cache_store=shared_cache,
        )
        ctrl.mark_native_mount()
        peer = AgentChatController(
            AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="hub")]])),
            queue_service=stub_queue,
            cache_store=shared_cache,
        )
        peer.mark_native_mount()

        ticket = await ctrl.turns_async(ChatRequest(message="Hello hub"), context=owner_ctx)
        with pytest.raises(SessionNotFoundError):
            await peer.get_turn_stream(ticket.turn_id, context=other_ctx)
        marker = await peer.get_turn_stream(ticket.turn_id, context=owner_ctx)
        assert type(marker) is TopicSubscription
        assert marker.topic == f"turn:{ticket.turn_id}"
    finally:
        sse_capture(False)
        shared_cache.close()


async def test_turns_async_without_queue_service_uses_local_create_task_and_owner_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """queue_service=None preserves local asyncio.create_task execution and owner isolation."""
    spawned: list[asyncio.Task[Any]] = []
    real_create_task = asyncio.create_task

    def _spy_create_task(coro: Any, *args: Any, **kwargs: Any) -> asyncio.Task[Any]:
        code = getattr(coro, "cr_code", None)
        is_controller_task = code is not None and code.co_name == "_background_task"
        task = real_create_task(coro, *args, **kwargs)
        if is_controller_task:
            spawned.append(task)
        return task

    monkeypatch.setattr("vertebra.agent.controller.asyncio.create_task", _spy_create_task)
    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    other_ctx = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))
    controller = AgentChatController(
        AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="Local task reply")]]))
    )
    ticket = await controller.turns_async(ChatRequest(message="Local turn"), context=owner_ctx)
    assert len(spawned) == 1

    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(ticket.turn_id, context=other_ctx)

    async with asyncio.timeout(2):
        frames = [
            frame async for frame in python_stream(await controller.get_turn_stream(ticket.turn_id, context=owner_ctx))
        ]
    assert any(b"Local task reply" in frame for frame in frames)
    assert b"event: done\n" in frames[-1]


@pytest.mark.parametrize(
    ("mode", "task_name", "service_tier"),
    [
        ("queued", "vertebra.agent.turn", "priority"),
        ("queued", "custom.agent.turn", "flex"),
        ("local", "vertebra.agent.turn", "standard"),
    ],
)
async def test_controller_queued_generation_and_replay(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    task_name: str,
    service_tier: ServiceTier,
) -> None:
    """Queued turns preserve typed options, service_tier, owner checks, replay after cursor, failure cleanup, and local fallback."""
    seen_options: list[tuple[GenerationOptions | None, ServiceTier | None]] = []

    class RecordingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
            generation_options: GenerationOptions | None = None,
            service_tier: ServiceTier | None = None,
        ) -> AsyncIterator[ModelDelta]:
            seen_options.append((generation_options, service_tier))
            yield ModelDelta(event_type="delta", text="First ")
            yield ModelDelta(event_type="delta", text="Second")

    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    other_ctx = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="acme"))
    gen_opts = GenerationOptions(temperature=0.2, max_tokens=64, service_tier=service_tier)
    chat_req = ChatRequest(
        message="Replay please",
        session_id="sess-replay",
        generation_options=gen_opts,
        service_tier=service_tier,
    )

    if mode == "local":
        spawned: list[asyncio.Task[Any]] = []
        real_create_task = asyncio.create_task

        def _spy_create_task(coro: Any, *args: Any, **kwargs: Any) -> asyncio.Task[Any]:
            code = getattr(coro, "cr_code", None)
            is_controller_task = code is not None and code.co_name == "_background_task"
            task = real_create_task(coro, *args, **kwargs)
            if is_controller_task:
                spawned.append(task)
            return task

        monkeypatch.setattr("vertebra.agent.controller.asyncio.create_task", _spy_create_task)
        controller = AgentChatController(AgentRuntime(model_provider=RecordingProvider()))
        ticket = await controller.turns_async(chat_req, context=owner_ctx)
        assert len(spawned) == 1
        with pytest.raises(SessionNotFoundError):
            await controller.get_turn_stream(ticket.turn_id, context=other_ctx)
        async with asyncio.timeout(2):
            all_frames = [
                frame
                async for frame in python_stream(await controller.get_turn_stream(ticket.turn_id, context=owner_ctx))
            ]
        assert any(b"First " in frame for frame in all_frames)
        assert b"event: done\n" in all_frames[-1]
        assert seen_options == [(gen_opts, service_tier)]
        await controller.aclose()
        return

    shared_cache = SyncCacheStore("memory://")
    shared_sessions = MemorySessionStore()
    stub_queue = _StubQueueService()
    enqueue_ctrl = AgentChatController(
        AgentRuntime(model_provider=RecordingProvider()),
        session_store=shared_sessions,
        queue_service=stub_queue,
        stream_broker=CacheSseStreamBroker(store=shared_cache, ttl_seconds=120.0),
        turn_task_name=task_name,
    )
    worker_ctrl = AgentChatController(
        AgentRuntime(model_provider=RecordingProvider()),
        session_store=shared_sessions,
        queue_service=stub_queue,
        stream_broker=CacheSseStreamBroker(store=shared_cache, ttl_seconds=120.0),
        turn_task_name=task_name,
    )
    peer_ctrl = AgentChatController(
        AgentRuntime(model_provider=RecordingProvider()),
        session_store=shared_sessions,
        queue_service=stub_queue,
        stream_broker=CacheSseStreamBroker(store=shared_cache, ttl_seconds=120.0),
        turn_task_name=task_name,
    )
    failing_ctrl = AgentChatController(
        AgentRuntime(model_provider=RecordingProvider()),
        queue_service=_StubQueueService(fail_enqueue=True),
        cache_store=shared_cache,
        turn_task_name=task_name,
    )
    try:
        with pytest.raises(RuntimeError, match="queue unavailable"):
            await failing_ctrl.turns_async(chat_req, context=owner_ctx)
        assert failing_ctrl._queued_turns == {}

        ticket = await enqueue_ctrl.turns_async(chat_req, context=owner_ctx)
        assert len(stub_queue.calls) == 1
        enqueued_name, enqueued_payload = stub_queue.calls[0]
        assert enqueued_name == task_name
        assert enqueued_payload["request"]["service_tier"] == service_tier
        assert enqueued_payload["request"]["generation_options"]["temperature"] == 0.2

        await worker_ctrl.execute_queued_turn(encode_json_bytes(enqueued_payload))
        assert seen_options == [(gen_opts, service_tier)]

        with pytest.raises(SessionNotFoundError):
            await peer_ctrl.get_turn_stream(ticket.turn_id, context=other_ctx)

        async with asyncio.timeout(2):
            replayed_after_1 = [
                frame
                async for frame in python_stream(
                    await peer_ctrl.get_turn_stream(ticket.turn_id, last_event_id="1", context=owner_ctx)
                )
            ]
        assert all(b"First " not in frame for frame in replayed_after_1)
        assert any(b"Second" in frame for frame in replayed_after_1)
        assert b"event: done\n" in replayed_after_1[-1]
    finally:
        shared_cache.close()


class _ApprovalReply(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    approved: bool


def _build_resumable_workflow() -> Workflow:
    @node
    async def wait_input(ctx: WorkflowContext, seed: Any) -> RequestInput:
        return RequestInput(
            interrupt_id="gate-1",
            message="Approve run",
            payload={"seed": seed},
            response_schema=_ApprovalReply,
        )

    @node
    async def complete_run(ctx: WorkflowContext, reply: dict[str, Any]) -> dict[str, Any]:
        return {"approved": reply["approved"], "run_id": ctx.run_id}

    return Workflow("controller_resume_wf", (Edge(source=wait_input, target=complete_run),))


@pytest.mark.parametrize(
    ("raw_run_id", "decoded_run_id", "body", "use_engine", "expected_status"),
    [
        ("run%201", "run 1", b'{"interrupt_id": "gate-1", "response": {"approved": true}}', True, 200),
        ("ns%3Arun-2", "ns:run-2", b'{"interrupt_id": "gate-1", "response": {"approved": false}}', True, 200),
        ("run%201", "run 1", b"{not-json", True, 400),
        ("run%201", "run 1", b'{"interrupt_id": "gate-1", "unexpected": 1}', True, 400),
        ("run%201", "run 1", b'{"interrupt_id": "wrong-gate", "response": {"approved": true}}', True, 400),
        ("run%201", "run 1", b'{"interrupt_id": "gate-1", "response": {"approved": "bad"}}', True, 400),
        ("missing-run", "missing-run", b'{"interrupt_id": "gate-1", "response": {"approved": true}}', True, 404),
        ("run%201", "run 1", b'{"interrupt_id": "gate-1", "response": {"approved": true}}', False, 404),
        ("", "", b'{"interrupt_id": "gate-1", "response": {"approved": true}}', True, 404),
        ("a/b", "a/b", b'{"interrupt_id": "gate-1", "response": {"approved": true}}', True, 404),
    ],
)
async def test_controller_workflow_resume_endpoint(
    raw_run_id: str,
    decoded_run_id: str,
    body: bytes,
    use_engine: bool,
    expected_status: int,
) -> None:
    """POST /agent/workflows/{run_id}/resume URL-decodes run_id and returns 200, 400, or 404 appropriately."""
    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    wf = _build_resumable_workflow()
    shared_cache = AsyncCacheStore("memory://", key_prefix="vtb:test:ctrl_wf:")
    store = CacheWorkflowCheckpointStore(shared_cache, key_prefix="vtb:test:ctrl_wf:")
    engine = WorkflowEngine(store=store, workflows=[wf]) if use_engine else None
    try:
        if engine is not None and decoded_run_id in ("run 1", "ns:run-2"):
            paused = await engine.run(wf, input="start", run_id=decoded_run_id, context=owner_ctx)
            assert paused.status == "paused"

        controller = AgentChatController(
            AgentRuntime(model_provider=DummyMockModel([[ModelDelta(event_type="delta", text="ok")]])),
            workflow_engine=engine,
        )
        assert WorkflowResumeRequest.__struct_config__.forbid_unknown_fields is True

        path = f"/agent/workflows/{raw_run_id}/resume" if raw_run_id else "/agent/workflows//resume"
        status, _, resp_body = await controller.handle_request("POST", path, {}, body, context=owner_ctx)
        assert status == expected_status
        assert isinstance(resp_body, bytes)
        parsed = decode_json(resp_body)
        if expected_status == 200:
            assert parsed["status"] == "ok"
            assert parsed["run_id"] == decoded_run_id
            assert parsed["interrupt_id"] == "gate-1"
            assert parsed["workflow_status"] == "completed"
            assert parsed["output"]["run_id"] == decoded_run_id
            assert parsed["pending_interrupts"] == []
            assert "complete_run" in parsed["completed_nodes"]
    finally:
        await shared_cache.aclose()


@pytest.mark.parametrize("mode", ["turns", "chat"])
async def test_controller_forwards_generation_options_and_flushes_buffered_store(mode: str) -> None:
    """ChatRequest.generation_options and service_tier reach TurnRequest, and BufferedSessionStore flushes before completion."""
    captured: list[tuple[GenerationOptions | None, ServiceTier | None]] = []

    class OptionsProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
            generation_options: GenerationOptions | None = None,
            service_tier: ServiceTier | None = None,
        ) -> AsyncIterator[ModelDelta]:
            captured.append((generation_options, service_tier))
            yield ModelDelta(event_type="delta", text="Flushed answer")

    backing = MemorySessionStore()
    buffered = BufferedSessionStore(backing)
    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    owner_key = owner_ctx.identity.owner_key()
    assert owner_key is not None
    gen_opts = GenerationOptions(temperature=0.4, max_tokens=128, service_tier="flex")
    controller = AgentChatController(
        AgentRuntime(model_provider=OptionsProvider()),
        session_store=buffered,
    )
    req = ChatRequest(
        message="Check flush",
        session_id="sess-flush",
        generation_options=gen_opts,
        service_tier="priority",
    )

    if mode == "turns":
        result = await controller.turns(req, context=owner_ctx)
        assert result.response == "Flushed answer"
        persisted = await backing.load(owner_key, "sess-flush")
        assert persisted is not None
        assert [m.content for m in persisted] == ["Check flush", "Flushed answer"]
    else:
        stream = await controller.chat(req, context=owner_ctx)
        saw_done = False
        async for raw_frame in stream:
            if b"event: done\n" in raw_frame:
                persisted_before_done = await backing.load(owner_key, "sess-flush")
                assert persisted_before_done is not None
                assert [m.content for m in persisted_before_done] == ["Check flush", "Flushed answer"]
                saw_done = True
        assert saw_done is True

    assert captured == [(gen_opts, "priority")]


@pytest.mark.parametrize("decision", ["approve", "reject"])
async def test_controller_decide_confirmation_async_cache_store_and_aclose(
    decision: Literal["approve", "reject"],
) -> None:
    """decide_confirmation uses async ConfirmationGate methods on CacheConfirmationStore and aclose cleans local tasks and flushes."""
    cache_store = SyncCacheStore("memory://")
    confirm_store = CacheConfirmationStore(cache_store)
    gate = AsyncConfirmationGate(store=confirm_store)
    owner_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
    owner_key = owner_ctx.identity.owner_key()
    ticket = await gate.request_confirmation("run_cmd", "call-1", {"cmd": "ls"}, owner_id=owner_key)

    backing = MemorySessionStore()
    buffered = BufferedSessionStore(backing)
    gate_started = asyncio.Event()
    release_gate = asyncio.Event()

    class HangingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            gate_started.set()
            await release_gate.wait()
            yield ModelDelta(event_type="delta", text="never")

    controller = AgentChatController(
        AgentRuntime(model_provider=HangingProvider(), confirmation_gate=gate),
        session_store=buffered,
    )
    try:
        res = await controller.decide_confirmation(
            ticket.token,
            ConfirmationDecisionRequest(decision=decision, reason="tested"),
            context=owner_ctx,
        )
        assert res == {"status": "ok", "decision": decision, "token": ticket.token}
        updated_ticket = await gate.get_ticket(ticket.token)
        assert updated_ticket is not None
        assert updated_ticket.status == ("approved" if decision == "approve" else "rejected")

        await buffered.save(owner_key or "anonymous", "pending-close", [AgentMessage(role="user", content="unsaved")])
        await controller.turns_async(ChatRequest(message="hang"), context=owner_ctx)
        await gate_started.wait()
        assert len(controller._background_tasks) == 1
        await controller.aclose()
        assert len(controller._background_tasks) == 0
        flushed = await backing.load(owner_key or "anonymous", "pending-close")
        assert flushed is not None
        assert [m.content for m in flushed] == ["unsaved"]
    finally:
        cache_store.close()


async def test_controller_queued_turns_bounded_by_max_queued_turns() -> None:
    """AgentChatController evicts oldest queued turns when exceeding max_queued_turns."""
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider), max_queued_turns=2)
    try:
        first = await _finish_turn(controller, provider)
        second = await _finish_turn(controller, provider)
        third = await _finish_turn(controller, provider)

        assert len(controller._queued_turns) <= 2
        assert list(controller._queued_turns) == [second, third]
        with pytest.raises(SessionNotFoundError):
            await controller.get_turn_stream(first)
    finally:
        await controller.aclose()


async def test_controller_remote_queue_schedules_fallback_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remote queue turns without a shared broker schedule a fallback expiry deadline on enqueue."""
    clock = _TurnClock()
    monkeypatch.setattr("vertebra.agent.controller.time.monotonic", clock)

    class _NoopQueueService:
        async def enqueue(self, name: str, *, payload: dict[str, Any]) -> None:
            _ = (name, payload)

    controller = AgentChatController(
        AgentRuntime(model_provider=_GatedProvider()),
        queue_service=_NoopQueueService(),
        max_queued_turns=2,
    )
    ticket = await controller.turns_async(ChatRequest(message="remote"))
    assert ticket.turn_id in controller._queued_turns
    clock.now += 3600.0
    with pytest.raises(SessionNotFoundError):
        await controller.get_turn_stream(ticket.turn_id)
    assert ticket.turn_id not in controller._queued_turns
