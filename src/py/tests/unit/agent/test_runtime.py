"""Unit tests for AgentRuntime turns, streaming, handoffs, retries, and backpressure."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import Any, Literal

import anyio
import pytest

from tests.unit.agent._doubles import DummyMockModel
from vertebra.agent import (
    Agent,
    AgentContext,
    AgentGroup,
    AgentMessage,
    AgentRuntime,
    AgentStreamFrame,
    ConfirmationGate,
    ModelDelta,
    Tool,
    TurnBudget,
    TurnRequest,
)
from vertebra.agent.confirmation import ConfirmationTicket
from vertebra.agent.core.schema import ToolCall
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions, RetryPolicy
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.telemetry.genai import GenAiUsage


@pytest.mark.anyio
async def test_agent_runtime_tool_calling_and_budget() -> None:
    """Verify multi-turn tool calling loop and TurnBudget enforcement."""
    call_log: list[str] = []

    async def calculate_area(length: int, width: int) -> int:
        call_log.append(f"calc:{length}x{width}")
        return length * width

    calc_tool = Tool(
        name="calc_area",
        description="Compute rectangular area",
        fn=calculate_area,
        input_schema={"type": "object", "properties": {"length": {"type": "integer"}, "width": {"type": "integer"}}},
    )

    agent = Agent(
        name="MathAgent",
        description="Handles geometry calculations",
        tools=(calc_tool,),
    )

    deltas_step1 = [
        ModelDelta(
            event_type="tool_call",
            tool_name="calc_area",
            call_id="call_1",
            arguments={"length": 4, "width": 5},
        )
    ]
    deltas_step2 = [
        ModelDelta(
            event_type="delta",
            text="The area is 20 square units.",
            usage=GenAiUsage(input_tokens=15, output_tokens=10),
        )
    ]

    mock_model = DummyMockModel([deltas_step1, deltas_step2])
    runtime = AgentRuntime(model_provider=mock_model, default_agent=agent)

    req = TurnRequest(session_id="test_sess_1", message="What is the area of a 4x5 rectangle?")
    resp = await runtime.run_turn(req)

    assert resp.response == "The area is 20 square units."
    assert call_log == ["calc:4x5"]
    assert resp.agent_name == "MathAgent"
    assert resp.usage is not None and resp.usage.input_tokens > 0
    spans = {span.name: span for span in runtime.telemetry.span_exporter.get_spans()}
    assert spans["gen_ai.tool.calc_area"].parent_span_id == spans["gen_ai.agent.turn"].span_id
    assert spans["gen_ai.tool.calc_area"].attributes["gen_ai.tool.call.id"] == "call_1"


@pytest.mark.anyio
async def test_agent_group_specialist_transfer() -> None:
    """Verify specialist agent delegation via synthesized transfer_to_agent tool."""
    agent_triage = Agent(name="TriageAgent", description="Triages customer requests")
    agent_billing = Agent(name="BillingAgent", description="Handles invoices and refunds")

    group = AgentGroup(
        name="SupportTeam",
        agents=(agent_triage, agent_billing),
        default_agent_name="TriageAgent",
    )

    triage_tools = group.get_agent_tools("TriageAgent")
    assert any(t.name == "transfer_to_agent" for t in triage_tools)

    step1 = [
        ModelDelta(
            event_type="tool_call",
            tool_name="transfer_to_agent",
            call_id="call_transfer",
            arguments={"target_agent": "BillingAgent"},
        )
    ]
    step2 = [ModelDelta(event_type="delta", text="Hello from BillingAgent, I can help with invoices.")]

    mock_model = DummyMockModel([step1, step2])
    runtime = AgentRuntime(model_provider=mock_model, agent_group=group)

    resp = await runtime.run_turn(TurnRequest(session_id="sess_transfer", message="I need a refund"))
    assert resp.agent_name == "BillingAgent"
    assert "BillingAgent" in resp.response

    stream_model = DummyMockModel([step1, step2])
    stream_runtime = AgentRuntime(model_provider=stream_model, agent_group=group)
    frames = [
        frame
        async for frame in stream_runtime.stream_turn(
            TurnRequest(session_id="sess_transfer_stream", message="I need a refund")
        )
    ]
    assert any(frame.event_type == "agent_transfer" and frame.agent_name == "BillingAgent" for frame in frames)
    assert any(frame.event_type == "delta" and "BillingAgent" in frame.text for frame in frames)
    assert frames[-1].event_type == "done"
    assert frames[-1].agent_name == "BillingAgent"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("replay_tool", "replay_args"),
    [
        ("drop_db", {"db_name": "production"}),
        ("purge_audit_log", {"db_name": "staging"}),
    ],
    ids=["mutated-arguments", "different-tool"],
)
async def test_agent_runtime_confirmation_binds_tool_and_arguments(
    replay_tool: str,
    replay_args: dict[str, Any],
) -> None:
    """Verify run_turn and stream_turn reject approved tokens replayed for another tool or mutated arguments."""
    gate = ConfirmationGate()
    executed: list[tuple[str, str]] = []

    async def drop_db(db_name: str) -> str:
        executed.append(("drop_db", db_name))
        return f"dropped:{db_name}"

    async def purge_audit_log(db_name: str) -> str:
        executed.append(("purge_audit_log", db_name))
        return f"purged:{db_name}"

    agent = Agent(
        name="AdminAgent",
        tools=(
            Tool(name="drop_db", description="Drop database", fn=drop_db, requires_confirmation=True),
            Tool(
                name="purge_audit_log",
                description="Purge audit log",
                fn=purge_audit_log,
                requires_confirmation=True,
            ),
        ),
    )
    approved_ticket = gate.request_confirmation("drop_db", "call_initial", {"db_name": "staging"})
    assert gate.approve(approved_ticket.token) is True

    replay_step = [
        ModelDelta(
            event_type="tool_call",
            tool_name=replay_tool,
            call_id="call_replay",
            arguments=replay_args,
        )
    ]
    runtime = AgentRuntime(model_provider=DummyMockModel([replay_step]), default_agent=agent, confirmation_gate=gate)
    resp = await runtime.run_turn(
        TurnRequest(session_id="sess_bind", message="Run operation", confirmation_token=approved_ticket.token)
    )
    assert resp.status == "confirmation_required"
    assert resp.confirmation_token is not None
    assert resp.confirmation_token != approved_ticket.token
    assert executed == []

    stream_runtime = AgentRuntime(
        model_provider=DummyMockModel([replay_step]),
        default_agent=agent,
        confirmation_gate=gate,
    )
    frames = [
        frame
        async for frame in stream_runtime.stream_turn(
            TurnRequest(
                session_id="sess_bind_stream", message="Run operation", confirmation_token=approved_ticket.token
            )
        )
    ]
    assert frames[-1].event_type == "confirmation_required"
    assert frames[-1].tool_name == replay_tool
    assert executed == []


@pytest.mark.anyio
@pytest.mark.parametrize("streaming", [False, True])
async def test_multi_call_step_preserves_approved_ticket_when_sibling_call_blocks(streaming: bool) -> None:
    """Approved ticket is not consumed if a sibling tool call in the same step pauses for confirmation."""
    gate = ConfirmationGate()
    executed: list[str] = []

    async def drop_db(db_name: str) -> str:
        executed.append(f"drop:{db_name}")
        return db_name

    async def purge_audit_log(days: int) -> int:
        executed.append(f"purge:{days}")
        return days

    agent = Agent(
        name="AdminAgent",
        tools=(
            Tool(name="drop_db", description="Drop database", fn=drop_db, requires_confirmation=True),
            Tool(name="purge_audit_log", description="Purge audit log", fn=purge_audit_log, requires_confirmation=True),
        ),
    )
    approved = gate.request_confirmation("drop_db", "call_1", {"db_name": "staging"})
    assert gate.approve(approved.token) is True

    multi_step = [
        ModelDelta(event_type="tool_call", tool_name="drop_db", call_id="call_1", arguments={"db_name": "staging"}),
        ModelDelta(event_type="tool_call", tool_name="purge_audit_log", call_id="call_2", arguments={"days": 30}),
    ]
    runtime = AgentRuntime(model_provider=DummyMockModel([multi_step]), default_agent=agent, confirmation_gate=gate)
    req = TurnRequest(session_id="sess_multi", message="Clean staging", confirmation_token=approved.token)
    if streaming:
        frames = [frame async for frame in runtime.stream_turn(req)]
        assert frames[-1].event_type == "confirmation_required"
        assert frames[-1].tool_name == "purge_audit_log"
    else:
        resp = await runtime.run_turn(req)
        assert resp.status == "confirmation_required"
        assert resp.confirmation_ticket is not None
        assert resp.confirmation_ticket.tool_name == "purge_audit_log"
    still_approved = gate.get_ticket(approved.token)
    assert still_approved is not None
    assert still_approved.status == "approved"
    assert executed == []


def test_agent_runtime_takes_no_session_store() -> None:
    """AgentRuntime performs no session I/O and rejects a session store."""
    options: dict[str, Any] = {"sessions": object()}
    with pytest.raises(TypeError, match="sessions"):
        AgentRuntime(**options)


@pytest.mark.anyio
@pytest.mark.parametrize("emit_before_failure", [False, True])
async def test_stream_turn_retries_only_before_visible_output(emit_before_failure: bool) -> None:
    """A transient provider failure retries only before the client sees any output."""
    attempts = 0

    class InterruptedProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                if emit_before_failure:
                    yield ModelDelta(event_type="delta", text="Partial")
                raise ConnectionError("Connection lost")
            yield ModelDelta(event_type="delta", text="Recovered")

    runtime = AgentRuntime(
        model_provider=InterruptedProvider(),
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
    )
    frames = [frame async for frame in runtime.stream_turn(TurnRequest(prompt="Hello"))]
    assert [frame.event_type for frame in frames] == ["delta", "error" if emit_before_failure else "done"]
    assert frames[0].text == ("Partial" if emit_before_failure else "Recovered")
    assert attempts == (1 if emit_before_failure else 2)
    (sample,) = runtime.telemetry.genai_recorder.samples
    assert sample.attempts == attempts
    assert sample.time_to_first_chunk_seconds is not None
    assert sample.status == ("error" if emit_before_failure else "ok")
    turn_span = next(span for span in runtime.telemetry.span_exporter.get_spans() if span.name == "gen_ai.agent.turn")
    assert turn_span.attributes["vertebra.agent.turn.status"] == ("error" if emit_before_failure else "completed")
    assert turn_span.status_code == (500 if emit_before_failure else 200)


@pytest.mark.anyio
async def test_runtime_records_reported_model_cost_and_response_identity() -> None:
    """Terminal provider metadata reaches the same accounting used by the turn result."""
    model = DummyMockModel(
        [
            [
                ModelDelta(event_type="delta", text="Hello"),
                ModelDelta(
                    event_type="usage",
                    usage=GenAiUsage(input_tokens=12, output_tokens=8, cache_write_input_tokens=4),
                    response_model="served-model",
                    finish_reason="stop",
                    cost_usd=0.0123,
                ),
            ]
        ]
    )
    runtime = AgentRuntime(agent=Agent(name="Support", model="requested-model"), model_provider=model)

    response = await runtime.run_turn(TurnRequest(prompt="Hello"))

    assert response.cost_usd == 0.0123
    assert response.usage is not None and response.usage.cache_write_input_tokens == 4
    (sample,) = runtime.telemetry.genai_recorder.samples
    assert sample.model == "requested-model"
    assert sample.response_model == "served-model"
    assert sample.finish_reason == "stop"
    assert sample.usd_cost == 0.0123 and sample.cost_source == "reported"


@pytest.mark.anyio
async def test_agent_stream_keeps_inference_span_out_of_consumer_context() -> None:
    """Streaming and cross-task closure preserve the caller's active tracing span."""
    sdk = pytest.importorskip("opentelemetry.sdk.trace")
    trace = pytest.importorskip("opentelemetry.trace")
    tracer_provider = sdk.TracerProvider()
    tracer = tracer_provider.get_tracer(__name__)

    class WaitingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="First chunk")
            await anyio.sleep_forever()

    telemetry = AgentTelemetryRecorder(emit_otel=True, tracer_provider=tracer_provider)
    runtime = AgentRuntime(model_provider=WaitingProvider(), telemetry=telemetry)
    with tracer.start_as_current_span("request") as parent, anyio.fail_after(2):
        stream = runtime.stream_turn(TurnRequest(prompt="Hello"))
        frame = await anext(stream)
        assert frame.text == "First chunk"
        assert trace.get_current_span() is parent
        await asyncio.create_task(stream.aclose())
        assert trace.get_current_span() is parent
        model_span = next(span for span in telemetry.span_exporter.get_spans() if span.name == "gen_ai.chat")
        assert model_span.trace_id == f"{parent.get_span_context().trace_id:032x}"


@pytest.mark.anyio
async def test_runtime_preserves_provider_stream_scopes_and_incremental_usage() -> None:
    """Providers can wrap a stream in a deadline and emit multiple usage increments."""

    class ScopedProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            with anyio.fail_after(2):
                yield ModelDelta(event_type="delta", text="One", usage=GenAiUsage(input_tokens=3))
                yield ModelDelta(event_type="delta", text=" two", usage=GenAiUsage(input_tokens=4))

    runtime = AgentRuntime(model_provider=ScopedProvider())
    request = TurnRequest(prompt="Hello", budget=TurnBudget(max_input_tokens=6))
    response = await runtime.run_turn(request, context=AgentContext())

    assert response.status == "budget_exceeded"
    assert response.text == "One two"
    assert response.usage is not None and response.usage.input_tokens == 7


@pytest.mark.anyio
async def test_runtime_resolves_configured_provider_after_handoff() -> None:
    """The receiving specialist uses its configured provider for the next model step."""
    triage = Agent(name="Triage")
    billing = Agent(name="Billing")
    triage_model = DummyMockModel(
        [
            ModelDelta(
                event_type="tool_call",
                tool_name="transfer_to_agent",
                call_id="route-1",
                arguments={"target_agent": "Billing"},
            )
        ]
    )
    billing_model = DummyMockModel([ModelDelta(event_type="delta", text="Billing can help.")])
    runtime = AgentRuntime(
        agent=AgentGroup("Support", [triage, billing]),
        model_provider=triage_model,
        model_providers={"Billing": billing_model},
    )

    response = await runtime.run_turn(TurnRequest(prompt="I need help with an invoice"))

    assert response.status == "completed"
    assert response.agent_name == "Billing"
    assert response.text == "Billing can help."
    assert triage_model.call_count == billing_model.call_count == 1
    assert [message.role for message in response.messages] == ["user", "assistant", "tool", "assistant"]


@pytest.mark.anyio
@pytest.mark.parametrize("streaming", [False, True])
async def test_caller_cancellation_closes_idle_provider(streaming: bool) -> None:
    """Cooperative cancellation interrupts a provider waiting for its first chunk."""
    started = anyio.Event()
    closed = anyio.Event()
    outcomes: list[str] = []

    class IdleProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            started.set()
            try:
                await anyio.sleep_forever()
                yield ModelDelta(event_type="delta", text="Unexpected output")
            finally:
                closed.set()

    runtime = AgentRuntime(model_provider=IdleProvider())
    context = AgentContext()

    async def run() -> None:
        request = TurnRequest(prompt="Hello")
        if streaming:
            frames = [frame async for frame in runtime.stream_turn(request, context=context)]
            assert len(frames) == 1
            assert frames[0].event_type == "error"
            assert frames[0].payload
            outcomes.append(frames[0].payload["status"])
        else:
            response = await runtime.run_turn(request, context=context)
            outcomes.append(response.status)

    with anyio.fail_after(2):
        async with anyio.create_task_group() as group:
            group.start_soon(run)
            await started.wait()
            context.cancellation_token.cancel()
    assert closed.is_set()
    assert outcomes == ["cancelled"]


@pytest.mark.anyio
async def test_stream_turn_delivers_batched_provider_deltas_in_order() -> None:
    """A batched provider reaches the stream in upstream order and its tool call executes."""
    single_delta_calls = 0
    steps = 0
    looked_up: list[str] = []

    async def lookup(city: str) -> str:
        looked_up.append(city)
        return "sunny"

    class BatchedProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            nonlocal single_delta_calls
            single_delta_calls += 1
            yield ModelDelta(event_type="delta", text="Unexpected output")

        async def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[Sequence[ModelDelta]]:
            nonlocal steps
            steps += 1
            if steps > 1:
                yield [ModelDelta(event_type="usage", raw_started=True), ModelDelta(event_type="delta", text="d")]
                return
            yield [
                ModelDelta(event_type="usage", raw_started=True),
                ModelDelta(event_type="delta", text="a"),
                ModelDelta(event_type="delta", text="b"),
            ]
            yield (ModelDelta(event_type="delta", text="c"),)
            yield [
                ModelDelta(event_type="usage", usage=GenAiUsage(input_tokens=3, output_tokens=2)),
                ModelDelta(event_type="tool_call", tool_name="lookup", call_id="call_1", arguments={"city": "Oslo"}),
            ]

    tool = Tool(
        name="lookup",
        description="Look up the weather",
        fn=lookup,
        input_schema={"type": "object", "properties": {"city": {"type": "string"}}},
    )
    runtime = AgentRuntime(model_provider=BatchedProvider(), default_agent=Agent(name="Weather", tools=(tool,)))

    frames = [frame async for frame in runtime.stream_turn(TurnRequest(prompt="Hello"))]

    assert [(frame.event_type, frame.text) for frame in frames] == [
        ("delta", "a"),
        ("delta", "b"),
        ("delta", "c"),
        ("tool_call", ""),
        ("tool_result", ""),
        ("delta", "d"),
        ("done", ""),
    ]
    assert frames[3].payload == {"city": "Oslo"}
    assert frames[4].payload == {"output": "sunny", "error": None, "is_error": False}
    assert frames[-1].usage == GenAiUsage(input_tokens=3, output_tokens=2)
    assert looked_up == ["Oslo"]
    assert steps == 2
    assert single_delta_calls == 0
    response = await runtime.run_turn(TurnRequest(prompt="Hello"))
    assert response.text == "d"
    assert single_delta_calls == 0


@pytest.mark.anyio
@pytest.mark.parametrize("emit_before_failure", [False, True])
async def test_batched_provider_retries_only_before_visible_output(emit_before_failure: bool) -> None:
    """A batched provider failure retries only before the client sees any output."""
    attempts = 0

    class InterruptedProvider:
        async def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[Sequence[ModelDelta]]:
            nonlocal attempts
            attempts += 1
            yield [ModelDelta(event_type="usage", raw_started=True)]
            yield []
            if attempts == 1:
                if emit_before_failure:
                    yield [ModelDelta(event_type="delta", text="Partial")]
                raise ConnectionError("Connection lost")
            yield [ModelDelta(event_type="delta", text="Recovered")]

    runtime = AgentRuntime(
        model_provider=InterruptedProvider(),
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
    )
    frames = [frame async for frame in runtime.stream_turn(TurnRequest(prompt="Hello"))]

    assert [frame.event_type for frame in frames] == ["delta", "error" if emit_before_failure else "done"]
    assert frames[0].text == ("Partial" if emit_before_failure else "Recovered")
    assert attempts == (1 if emit_before_failure else 2)
    (sample,) = runtime.telemetry.genai_recorder.samples
    assert sample.attempts == attempts
    assert sample.time_to_first_chunk_seconds is not None
    assert sample.status == ("error" if emit_before_failure else "ok")


@pytest.mark.anyio
async def test_stream_turn_applies_backpressure_and_resumes() -> None:
    """A provider that never awaits is parked while the consumer is not reading."""
    produced = 0

    class EagerProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            nonlocal produced
            for index in range(1000):
                produced += 1
                yield ModelDelta(event_type="delta", text=str(index))

    runtime = AgentRuntime(model_provider=EagerProvider())
    with anyio.fail_after(10):
        stream = runtime.stream_turn(TurnRequest(prompt="Hello"))
        first = await anext(stream)
        for _ in range(5):
            await anyio.sleep(0)
        assert first.text == "0"
        assert 0 < produced <= 128
        rest = [frame async for frame in stream]

    assert produced == 1000
    assert [frame.text for frame in rest[:-1]] == [str(index) for index in range(1, 1000)]
    assert rest[-1].event_type == "done"


@pytest.mark.anyio
async def test_stream_turn_surfaces_turn_failure_after_queued_frames() -> None:
    """Frames queued before a turn failure reach the consumer ahead of the exception."""
    compactions = 0

    async def lookup() -> str:
        return "sunny"

    def compact(messages: list[AgentMessage]) -> Sequence[AgentMessage]:
        nonlocal compactions
        compactions += 1
        if compactions == 2:
            raise RuntimeError("Compaction failed")
        return messages

    model = DummyMockModel(
        [
            [
                ModelDelta(event_type="delta", text="Checking"),
                ModelDelta(event_type="tool_call", tool_name="lookup", call_id="call_1", arguments={}),
            ]
        ]
    )
    tool = Tool(name="lookup", description="Look up the weather", fn=lookup, input_schema={"type": "object"})
    runtime = AgentRuntime(
        model_provider=model, default_agent=Agent(name="Weather", tools=(tool,)), compaction_hook=compact
    )
    frames: list[AgentStreamFrame] = []
    event_types: list[str] = []

    with pytest.raises(RuntimeError, match="Compaction failed"):
        async for frame in runtime.stream_turn(TurnRequest(prompt="Hello")):
            frames.append(frame)
            event_types.append(frame.event_type)

    assert event_types == ["delta", "tool_call", "tool_result"]
    assert frames[0].text == "Checking"


@pytest.mark.anyio
async def test_run_turn_runs_in_the_callers_task() -> None:
    """A buffered turn drives its provider without leaving the awaiting task."""
    provider_tasks: list[asyncio.Task[Any] | None] = []

    class RecordingProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            provider_tasks.append(asyncio.current_task())
            yield ModelDelta(event_type="delta", text="Hello")
            await anyio.sleep(0)
            provider_tasks.append(asyncio.current_task())

    runtime = AgentRuntime(model_provider=RecordingProvider())
    response = await runtime.run_turn(TurnRequest(prompt="Hello"), context=AgentContext())

    assert response.text == "Hello"
    assert provider_tasks == [asyncio.current_task(), asyncio.current_task()]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["run_turn", "stream_turn"])
async def test_agent_runtime_single_use_confirmation_rejects_replay(mode: str) -> None:
    """Approved confirmation tokens execute once in run_turn and stream_turn and reject replay."""
    gate = ConfirmationGate()
    executed: list[str] = []

    async def drop_db(db_name: str) -> str:
        executed.append(db_name)
        return f"dropped:{db_name}"

    agent = Agent(
        name="AdminAgent",
        tools=(Tool(name="drop_db", description="Drop database", fn=drop_db, requires_confirmation=True),),
    )
    ticket = gate.request_confirmation("drop_db", "call_1", {"db_name": "staging"})
    assert gate.approve(ticket.token) is True

    call_step = [
        ModelDelta(event_type="tool_call", tool_name="drop_db", call_id="call_1", arguments={"db_name": "staging"})
    ]
    done_step = [ModelDelta(event_type="delta", text="Completed.")]

    if mode == "run_turn":
        runtime = AgentRuntime(
            model_provider=DummyMockModel([call_step, done_step, call_step]),
            default_agent=agent,
            confirmation_gate=gate,
        )
        first_resp = await runtime.run_turn(
            TurnRequest(session_id="s1", message="Drop staging", confirmation_token=ticket.token)
        )
        assert first_resp.status == "completed"
        assert executed == ["staging"]

        replay_resp = await runtime.run_turn(
            TurnRequest(session_id="s1", message="Drop staging again", confirmation_token=ticket.token)
        )
        assert replay_resp.status == "confirmation_required"
        assert replay_resp.confirmation_token is not None
        assert replay_resp.confirmation_token != ticket.token
        assert executed == ["staging"]
    else:
        runtime = AgentRuntime(
            model_provider=DummyMockModel([call_step, done_step, call_step]),
            default_agent=agent,
            confirmation_gate=gate,
        )
        first_frames = [
            frame
            async for frame in runtime.stream_turn(
                TurnRequest(session_id="s1", message="Drop staging", confirmation_token=ticket.token)
            )
        ]
        assert first_frames[-1].event_type == "done"
        assert executed == ["staging"]

        replay_frames = [
            frame
            async for frame in runtime.stream_turn(
                TurnRequest(session_id="s1", message="Drop staging again", confirmation_token=ticket.token)
            )
        ]
        assert replay_frames[-1].event_type == "confirmation_required"
        assert replay_frames[-1].payload is not None
        assert replay_frames[-1].payload["token"] != ticket.token
        assert executed == ["staging"]


@pytest.mark.anyio
async def test_transfer_to_agent_blocked_from_non_coordinator() -> None:
    """Only the AgentGroup coordinator/default agent may perform transfer_to_agent handoffs."""
    coordinator = Agent(name="Coordinator")
    specialist = Agent(name="Specialist")
    other = Agent(name="Other")
    group = AgentGroup("Team", [coordinator, specialist, other], default_agent="Coordinator")
    step1 = [
        ModelDelta(
            event_type="tool_call",
            tool_name="transfer_to_agent",
            call_id="c1",
            arguments={"target_agent": "Other"},
        )
    ]
    step2 = [ModelDelta(event_type="delta", text="Stayed in Specialist")]
    runtime = AgentRuntime(model_provider=DummyMockModel([step1, step2]), agent=group)
    resp = await runtime.run_turn(TurnRequest(message="try transfer", agent_name="Specialist"))
    assert resp.agent_name == "Specialist"


@pytest.mark.anyio
async def test_runtime_extra_tools_are_session_scoped_and_do_not_mutate_agent() -> None:
    """extra_tools passed to run_turn/stream_turn are available only for that call."""
    calls: list[str] = []

    def temp_tool(label: str) -> str:
        calls.append(label)
        return f"temp:{label}"

    session_tool = Tool(
        temp_tool,
        name="temp_tool",
        description="Session-scoped helper tool",
    )
    agent = Agent(name="ScopedAgent")
    step_call = [ModelDelta(event_type="tool_call", call_id="c1", tool_name="temp_tool", arguments={"label": "a"})]
    step_done = [ModelDelta(event_type="delta", text="done")]
    runtime = AgentRuntime(
        model_provider=DummyMockModel([step_call, step_done, step_call, step_done]),
        agent=agent,
    )

    resp1 = await runtime.run_turn(TurnRequest(message="first"), extra_tools=(session_tool,))
    assert resp1.status == "completed"
    assert calls == ["a"]
    assert agent.tools == ()

    resp2 = await runtime.run_turn(TurnRequest(message="second"))
    assert resp2.status == "completed"
    assert calls == ["a"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("decision", "expected_status", "expected_executed"),
    [
        ("approve", "completed", ["first", "second"]),
        ("reject", "completed", []),
        ("cancel", "cancelled", []),
    ],
    ids=["approve-batch", "reject-batch", "cancel-batch"],
)
async def test_runtime_approval_handler_multi_tool_batch(
    decision: Literal["approve", "reject", "cancel"],
    expected_status: str,
    expected_executed: list[str],
) -> None:
    """approval_handler resolves multi-tool confirmation batches mid-turn in both run_turn and stream_turn."""
    executed: list[str] = []
    seen_tools: list[str] = []

    def risky_action(target: str) -> str:
        executed.append(target)
        return f"ok:{target}"

    risky_tool = Tool(
        risky_action,
        name="risky_action",
        description="Requires confirmation",
        requires_confirmation=True,
    )

    async def handle_approval(
        _ticket: ConfirmationTicket,
        target_tool: Tool,
        _call: ToolCall,
    ) -> Literal["approve", "reject", "cancel"]:
        seen_tools.append(target_tool.name)
        return decision

    batch_step = [
        ModelDelta(event_type="tool_call", call_id="c1", tool_name="risky_action", arguments={"target": "first"}),
        ModelDelta(event_type="tool_call", call_id="c2", tool_name="risky_action", arguments={"target": "second"}),
    ]
    done_step = [ModelDelta(event_type="delta", text="finished")]
    runtime = AgentRuntime(
        model_provider=DummyMockModel([batch_step, done_step]),
        agent=Agent(name="Ops", tools=(risky_tool,)),
    )

    final_status: list[str] = []

    async def capture_complete(response: Any) -> None:
        final_status.append(response.status)

    frames = [
        frame
        async for frame in runtime.stream_turn(
            TurnRequest(message="run both"),
            on_complete=capture_complete,
            approval_handler=handle_approval,
        )
    ]

    assert executed == expected_executed
    assert seen_tools
    assert final_status == [expected_status]
    assert frames[-1].event_type == ("error" if expected_status == "cancelled" else "done")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"temperature": -0.1},
        {"temperature": float("nan")},
        {"temperature": float("inf")},
        {"temperature": True},
        {"max_tokens": 0},
        {"max_tokens": -4},
        {"max_tokens": True},
        {"top_p": 0.0},
        {"top_p": -0.5},
        {"top_p": 1.1},
        {"top_p": float("nan")},
        {"top_p": True},
        {"top_k": 0},
        {"top_k": -1},
        {"top_k": False},
        {"stop_sequences": ("",)},
        {"stop_sequences": ("END", "")},
    ],
    ids=[
        "neg-temp",
        "nan-temp",
        "inf-temp",
        "bool-temp",
        "zero-max-tokens",
        "neg-max-tokens",
        "bool-max-tokens",
        "zero-top-p",
        "neg-top-p",
        "gt-one-top-p",
        "nan-top-p",
        "bool-top-p",
        "zero-top-k",
        "neg-top-k",
        "bool-top-k",
        "empty-stop-seq",
        "mixed-empty-stop-seq",
    ],
)
def test_generation_options_rejects_invalid_values(kwargs: dict[str, Any]) -> None:
    """GenerationOptions rejects out-of-range, non-finite, boolean, and empty stop values."""
    with pytest.raises(ValueError):
        GenerationOptions(**kwargs)


@pytest.mark.anyio
async def test_agent_runtime_aclose_deduplicates_providers_and_is_idempotent() -> None:
    """AgentRuntime.aclose closes shared async and sync providers once each and is idempotent."""

    class AsyncClosingProvider:
        def __init__(self) -> None:
            self.aclose_calls = 0

        async def aclose(self) -> None:
            self.aclose_calls += 1

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="")

    class SyncClosingProvider:
        def __init__(self) -> None:
            self.close_calls = 0

        def close(self) -> None:
            self.close_calls += 1

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="")

    shared_async = AsyncClosingProvider()
    specialist_sync = SyncClosingProvider()
    stateless = DummyMockModel([])

    runtime = AgentRuntime(
        model_provider=shared_async,
        model_providers={
            "primary": shared_async,
            "secondary": specialist_sync,
            "secondary_alias": specialist_sync,
            "stateless": stateless,
        },
    )

    await runtime.aclose()
    await runtime.aclose()

    assert shared_async.aclose_calls == 1
    assert specialist_sync.close_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["stream_chat", "stream_chat_batches"])
@pytest.mark.parametrize("with_caller_context", [True, False])
async def test_turn_request_generation_options_propagate_on_forked_context(
    mode: str,
    with_caller_context: bool,
) -> None:
    """TurnRequest.generation binds onto a forked AgentContext.metadata passed to the provider."""
    seen_contexts: list[AgentContext | None] = []
    options = GenerationOptions(
        temperature=0.2,
        max_tokens=128,
        top_p=0.9,
        top_k=40,
        stop_sequences=("END",),
    )

    class SingleProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            seen_contexts.append(context)
            yield ModelDelta(event_type="delta", text="ok")

    class BatchedProvider:
        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="")

        async def stream_chat_batches(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[Sequence[ModelDelta]]:
            seen_contexts.append(context)
            yield [ModelDelta(event_type="delta", text="ok")]

    provider = SingleProvider() if mode == "stream_chat" else BatchedProvider()
    runtime = AgentRuntime(model_provider=provider)
    caller_context = AgentContext(metadata={"trace": "keep"}) if with_caller_context else None

    response = await runtime.run_turn(
        TurnRequest(prompt="hello", generation=options),
        context=caller_context,
    )

    assert response.text == "ok"
    assert len(seen_contexts) == 1
    received = seen_contexts[0]
    assert received is not None
    assert received.metadata[GENERATION_OPTIONS_CONTEXT_KEY] == options
    if caller_context is not None:
        assert received is not caller_context
        assert received.metadata["trace"] == "keep"
        assert received.cancellation_token is caller_context.cancellation_token
        assert GENERATION_OPTIONS_CONTEXT_KEY not in caller_context.metadata


@pytest.mark.anyio
async def test_agent_runtime_aclose_closes_remaining_providers_after_failure() -> None:
    """AgentRuntime.aclose closes all unique providers even when an earlier close raises."""

    class FailingAsyncProvider:
        def __init__(self) -> None:
            self.aclose_calls = 0

        async def aclose(self) -> None:
            self.aclose_calls += 1
            raise RuntimeError("primary close failed")

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="")

    class HealthySyncProvider:
        def __init__(self) -> None:
            self.close_calls = 0

        def close(self) -> None:
            self.close_calls += 1

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="")

    failing = FailingAsyncProvider()
    healthy = HealthySyncProvider()
    runtime = AgentRuntime(model_provider=failing, model_providers={"secondary": healthy})

    with pytest.raises(RuntimeError, match="primary close failed"):
        await runtime.aclose()

    assert failing.aclose_calls == 1
    assert healthy.close_calls == 1
    await runtime.aclose()
    assert failing.aclose_calls == 1
    assert healthy.close_calls == 1
