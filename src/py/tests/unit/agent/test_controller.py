"""Unit tests for AgentChatController endpoints, streaming, replay, and approvals."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any

import anyio
import msgspec
import pytest

from tests.unit.agent._doubles import DummyMockModel
from tests.unit.agent._sse import python_stream
from vertebra.agent import (
    Agent,
    AgentChatController,
    AgentContext,
    AgentGroup,
    AgentMessage,
    AgentRuntime,
    AgentStreamFrame,
    CallerIdentity,
    ChatRequest,
    ConfirmationDecisionRequest,
    MemorySessionStore,
    ModelDelta,
    SessionNotFoundError,
    Tool,
    agent_turn_channel,
)
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.anyio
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


@pytest.mark.anyio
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
        with anyio.fail_after(2):
            frames = [frame async for frame in python_stream(stream)]
        assert sum(b"event: done\n" in frame for frame in frames) == 1

    history = (await controller.get_session("inventory", context=owner)).messages
    assert [message.role for message in history] == ["user", "assistant", "tool", "assistant"]
    assert observed[1] == history[:3]
    assert history[1].tool_calls[0].id == history[2].tool_call_id == "lookup-1"
    assert history[2].tool_result is not None
    assert history[2].tool_result.output == {"stock": 7}


@pytest.mark.anyio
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
            with anyio.fail_after(5):
                async for frame in stream:
                    if b"event: done\n" in frame:
                        assert len(saves) == turn
        assert [(session_id, size) for _, session_id, size in saves] == [("notes", 2 * n) for n in range(1, turn + 1)]

    assert len({saved_owner for saved_owner, _, _ in saves}) == 1


@pytest.mark.anyio
async def test_live_queued_stream_recovers_burst_from_replay() -> None:
    """Frames retained in replay are delivered even when the live subscriber queue fills."""
    ready = anyio.Event()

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
    with anyio.fail_after(2):
        opening = await anext(stream)
        assert opening.startswith(b"id: 1\n")
        ready.set()
        await anyio.wait_all_tasks_blocked()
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
    with anyio.fail_after(2):
        frames = [frame async for frame in python_stream(await controller.get_turn_stream(ticket.turn_id))]
    assert b"event: done\n" in frames[-1]
    return ticket.turn_id


@pytest.mark.anyio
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


@pytest.mark.anyio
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
    with anyio.fail_after(2):
        frames = [frame async for frame in python_stream(await controller.get_turn_stream(later))]
    assert b"event: done\n" in frames[-1]


@pytest.mark.anyio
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
    with anyio.fail_after(2):
        assert b"Working" in await anext(stream)
        provider.gate.set()
        frames = [frame async for frame in stream]
    assert b"event: done\n" in frames[-1]


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_turn_stream_reconnect_replays_after_cursor_and_ends_at_terminal() -> None:
    """A reconnect with Last-Event-ID reads only later frames; the terminal id yields an empty stream."""
    provider = _GatedProvider()
    controller = AgentChatController(AgentRuntime(model_provider=provider))
    turn_id = await _finish_turn(controller, provider)
    with anyio.fail_after(2):
        everything = [frame async for frame in python_stream(await controller.get_turn_stream(turn_id))]
        later = [frame async for frame in python_stream(await controller.get_turn_stream(turn_id, last_event_id="1"))]
        last_id = everything[-1].splitlines()[0].removeprefix(b"id: ").decode()
        after_terminal = [
            frame async for frame in python_stream(await controller.get_turn_stream(turn_id, last_event_id=last_id))
        ]
    assert later == everything[1:]
    assert after_terminal == []


@pytest.mark.anyio
async def test_turn_stream_on_hub_returns_marker_and_publishes_terminal_last(monkeypatch: pytest.MonkeyPatch) -> None:
    """Under a native mount with the hub ready, the route returns a marker and the turn ends with a terminal op."""
    from vertebra._vertebra import TopicSubscription, _sse_capture, _sse_captured, init_transport
    from vertebra.agent.core import sse_hub

    init_transport()
    _sse_capture()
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
        with anyio.fail_after(2):
            while not frames or frames[-1]["op"] != "terminal":
                frames += [frame for frame in _sse_captured() if frame["op"] in {"event", "terminal"}]
                await asyncio.sleep(0.01)
        assert all(frame["op"] == "event" for frame in frames[:-1])
        assert frames[-1]["event"] == "done"
    finally:
        _sse_capture(False)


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


@pytest.mark.anyio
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


@pytest.mark.anyio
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
