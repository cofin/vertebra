"""Unit tests for multimodal types, GenerationOptions, and structured Agent delegation."""

from collections.abc import AsyncIterator, Sequence
from typing import Any, Literal

import msgspec
import pytest

from vertebra.agent.agents import (
    FINISH_TASK_TOOL_NAME,
    TRANSFER_TOOL_NAME,
    Agent,
    AgentGroup,
    AgentMessage,
    bind_active_provider,
    build_finish_task_tool,
)
from vertebra.agent.core.schema import Tool, ToolArgumentError, ToolCall, execute_tool_calls, tool
from vertebra.agent.providers.types import (
    BinaryPart,
    ContentPart,
    FileUriPart,
    ModelCapabilities,
    ServiceTier,
    TextPart,
)
from vertebra.agent.runtime import GenerationOptions, ModelDelta
from vertebra.agent.workflow import Edge, RequestInput, Workflow, WorkflowContext, node


class _ResearchInput(msgspec.Struct, frozen=True):
    topic: str
    depth: int = 1


class _ResearchOutput(msgspec.Struct, frozen=True):
    summary: str
    confidence: float


class _StaticProvider:
    def __init__(self, reply_text: str) -> None:
        self._reply_text = reply_text
        self.seen_prompts: list[str] = []

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: Any = None,
    ) -> AsyncIterator[ModelDelta]:
        for msg in messages:
            if msg.role == "user":
                self.seen_prompts.append(msg.text_content)
        yield ModelDelta(event_type="delta", text=self._reply_text)


class _DuckWorkflow:
    def __init__(self, name: str, *, paused: bool = False) -> None:
        self.name = name
        self.edges = ()
        self.description = "Duck workflow"
        self.paused = paused

    async def run(self, ctx: WorkflowContext, node_input: Any = None) -> WorkflowContext:
        ctx.last_output = {"echo": node_input}
        if self.paused:
            ctx.status = "paused"
        return ctx


@pytest.mark.parametrize(
    ("raw_content", "expected_text", "expected_types"),
    [
        ("plain text", "plain text", ()),
        (
            [
                TextPart(text="hello ", cache_control="ephemeral"),
                BinaryPart(data=b"pngbytes", mime_type="image/png", filename="chart.png"),
                TextPart(text="world"),
                FileUriPart(uri="gs://bucket/report.pdf", mime_type="application/pdf", filename="report.pdf"),
            ],
            "hello world",
            (TextPart, BinaryPart, TextPart, FileUriPart),
        ),
    ],
    ids=["plain-str", "multimodal-parts-list"],
)
def test_content_parts_round_trip(
    raw_content: str | list[ContentPart],
    expected_text: str,
    expected_types: tuple[type[ContentPart], ...],
) -> None:
    """TextPart, BinaryPart, and FileUriPart serialize and decode into immutable tuples with text_content."""
    message = AgentMessage(role="user", content=raw_content)
    assert message.text_content == expected_text
    if expected_types:
        assert isinstance(message.content, tuple)
        assert tuple(type(part) for part in message.content) == expected_types

    encoded = msgspec.json.encode(message)
    decoded = msgspec.json.decode(encoded, type=AgentMessage)
    converted = msgspec.convert(msgspec.to_builtins(message), AgentMessage)
    assert decoded == message
    assert converted == message
    assert decoded.text_content == expected_text


@pytest.mark.parametrize(
    ("factory", "error_match"),
    [
        (lambda: BinaryPart(data=b"x", mime_type="   "), "mime_type"),
        (lambda: FileUriPart(uri=""), "uri"),
    ],
    ids=["blank-binary-mime", "blank-file-uri"],
)
def test_content_parts_reject_blank_required_fields(factory: Any, error_match: str) -> None:
    """BinaryPart and FileUriPart reject blank mime_type or uri values."""
    with pytest.raises(ValueError, match=error_match):
        factory()


@pytest.mark.parametrize(
    ("kwargs", "expected_tier", "expected_stop"),
    [
        (
            {
                "temperature": 0.0,
                "top_p": 1.0,
                "top_k": 40,
                "max_tokens": 512,
                "stop_sequences": ("END",),
                "seed": 7,
                "service_tier": "priority",
                "tool_choice": "auto",
                "prompt_cache_key": "cache-1",
                "extra": {"thinking_budget": 1024},
            },
            "priority",
            ("END",),
        ),
        (
            {"stop_sequences": (), "service_tier": "deferred"},
            "deferred",
            (),
        ),
    ],
    ids=["full-options", "empty-stop-tuple-and-deferred"],
)
def test_generation_options_and_capabilities_validation(
    kwargs: dict[str, Any],
    expected_tier: ServiceTier,
    expected_stop: tuple[str, ...],
) -> None:
    """GenerationOptions validates bounds, decodes JSON ServiceTier, derives schemas, and ModelCapabilities defaults hold."""
    schema = GenerationOptions.schema_from(_ResearchOutput)
    options = GenerationOptions(**kwargs, output_schema=schema)
    encoded = msgspec.json.encode(options)
    decoded = msgspec.json.decode(encoded, type=GenerationOptions)
    assert decoded.service_tier == expected_tier
    assert decoded.stop_sequences == expected_stop
    assert decoded.output_schema == schema

    caps = ModelCapabilities()
    assert caps.supports_streaming is True
    assert caps.supports_tools is True
    assert caps.supports_multimodal is False
    assert caps.supported_service_tiers == ("standard",)
    assert msgspec.json.decode(msgspec.json.encode(caps), type=ModelCapabilities) == caps


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"temperature": -0.1},
        {"temperature": float("nan")},
        {"top_p": 0.0},
        {"top_p": 1.5},
        {"top_k": 0},
        {"max_tokens": -5},
        {"stop_sequences": ("",)},
    ],
    ids=["neg-temp", "nan-temp", "zero-top-p", "gt1-top-p", "zero-top-k", "neg-max-tokens", "empty-stop"],
)
def test_generation_options_rejects_invalid_bounds(bad_kwargs: dict[str, Any]) -> None:
    """GenerationOptions rejects out-of-range sampling parameters and empty stop sequences."""
    with pytest.raises(ValueError):
        GenerationOptions(**bad_kwargs)


@pytest.mark.parametrize("mode", ["chat", "task", "single_turn"])
def test_agent_modes_and_reserved_tools(mode: Literal["chat", "task", "single_turn"]) -> None:
    """Agent constructs cleanly for valid modes and exposes its configured mode."""

    @tool()
    def echo(text: str) -> str:
        return text

    agent = Agent(name=f"agent_{mode}", mode=mode, tools=(echo,))
    assert agent.mode == mode
    assert agent.get_tool("echo") is echo


@pytest.mark.parametrize(
    ("kwargs", "error_match"),
    [
        ({"name": "bad", "mode": "invalid"}, "mode"),
        (
            {"name": "dup", "tools": (Tool(lambda: "a", name="dup_tool"), Tool(lambda: "b", name="dup_tool"))},
            "Duplicate tool name",
        ),
        (
            {"name": "res_transfer", "tools": (Tool(lambda: "a", name=TRANSFER_TOOL_NAME),)},
            TRANSFER_TOOL_NAME,
        ),
        (
            {"name": "res_finish", "tools": (Tool(lambda: "a", name=FINISH_TASK_TOOL_NAME),)},
            FINISH_TASK_TOOL_NAME,
        ),
    ],
    ids=["invalid-mode", "duplicate-tool", "reserved-transfer", "reserved-finish"],
)
def test_agent_rejects_invalid_mode_or_reserved_or_duplicate_tools(
    kwargs: dict[str, Any],
    error_match: str,
) -> None:
    """Agent rejects invalid mode values, duplicate tool names, and reserved delegation tool names."""
    with pytest.raises(ValueError, match=error_match):
        Agent(**kwargs)


@pytest.mark.anyio
@pytest.mark.parametrize("use_real_workflow", [True, False], ids=["real-workflow", "duck-workflow"])
async def test_agent_tools_auto_wraps_workflow_and_node(use_real_workflow: bool) -> None:
    """Workflow, Workflow-like, and @node tools wrap into Tool instances with skip_summarization=True."""

    @node
    async def step_one(ctx: WorkflowContext, node_input: Any) -> dict[str, Any]:
        """Run step one."""
        return {"step": 1, "input": node_input}

    @node
    async def interrupt_step(ctx: WorkflowContext, node_input: Any = None) -> RequestInput:
        return RequestInput(interrupt_id="ask", message="Need input")

    wf_entry: Any = (
        Workflow(
            "real_wf",
            edges=(Edge(source=step_one, target=interrupt_step),),
        )
        if use_real_workflow
        else _DuckWorkflow("duck_wf")
    )
    agent = Agent(name="builder", tools=(wf_entry, step_one))
    assert all(isinstance(t, Tool) for t in agent.tools)
    assert all(t.skip_summarization is True for t in agent.tools)

    wf_tool = agent.get_tool(wf_entry.name)
    node_tool = agent.get_tool("step_one")
    assert wf_tool is not None and node_tool is not None

    results = await execute_tool_calls(
        {t.name: t for t in agent.tools},
        (
            ToolCall(id="c1", name=wf_entry.name, arguments={"input": "payload"}),
            ToolCall(id="c2", name="step_one", arguments={"input": "hello"}),
        ),
    )
    assert len(results) == 2
    assert results[0].is_error is False
    assert results[0].skip_summarization is True
    assert results[1].is_error is False
    assert results[1].skip_summarization is True
    assert results[1].output == {"step": 1, "input": "hello"}
    if use_real_workflow:
        assert results[0].output["status"] == "paused"
        assert results[0].output["pending_interrupts"][0]["interrupt_id"] == "ask"
    else:
        assert results[0].output == {"echo": "payload"}


@pytest.mark.parametrize(
    "bad_tool", ["not-a-tool", 42, object(), lambda x: x], ids=["str", "int", "object", "plain-fn"]
)
def test_agent_tools_rejects_unknown_entries(bad_tool: Any) -> None:
    """Unknown tool entries in Agent.tools fail loudly with TypeError."""
    with pytest.raises(TypeError):
        Agent(name="bad_tools", tools=(bad_tool,))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("input_schema", "output_schema", "call_args", "reply_text", "expected_output", "expect_error"),
    [
        (
            _ResearchInput,
            _ResearchOutput,
            {"topic": "vertebra", "depth": 2},
            '{"summary": "fast", "confidence": 0.95}',
            _ResearchOutput(summary="fast", confidence=0.95),
            False,
        ),
        (
            {
                "type": "object",
                "properties": {"query": {"type": "string"}},
                "required": ["query"],
            },
            {
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"],
            },
            {"query": "status"},
            '{"answer": "green"}',
            {"answer": "green"},
            False,
        ),
        (
            _ResearchInput,
            _ResearchOutput,
            {"depth": 2},
            '{"summary": "ignored", "confidence": 1.0}',
            None,
            True,
        ),
        (
            _ResearchInput,
            _ResearchOutput,
            {"topic": "vertebra"},
            "not-valid-json",
            None,
            True,
        ),
    ],
    ids=["struct-schemas-valid", "dict-schemas-valid", "invalid-input", "malformed-output"],
)
async def test_agent_as_tool_input_and_output_validation(
    input_schema: type[msgspec.Struct] | dict[str, Any],
    output_schema: type[msgspec.Struct] | dict[str, Any],
    call_args: dict[str, Any],
    reply_text: str,
    expected_output: Any,
    expect_error: bool,
) -> None:
    """Agent.as_tool() validates inputs/outputs for Struct and JSON Schema dicts and propagates skip_summarization."""
    specialist = Agent(
        name="specialist",
        mode="single_turn",
        input_schema=input_schema,
        output_schema=output_schema,
    )
    provider = _StaticProvider(reply_text)
    delegated = specialist.as_tool(skip_summarization=True)
    assert delegated.skip_summarization is True

    with bind_active_provider(provider):
        if expect_error:
            with pytest.raises(ToolArgumentError):
                await delegated.invoke(call_args)
        else:
            result = await delegated.invoke(call_args)
            assert result == expected_output
            assert len(provider.seen_prompts) == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("finish_args", "expect_error"),
    [
        ({"summary": "done", "confidence": 0.9}, False),
        ({"summary": "missing-confidence"}, True),
    ],
    ids=["valid-finish-task", "invalid-finish-task"],
)
async def test_agent_group_typed_delegation_and_finish_task(
    finish_args: dict[str, Any],
    expect_error: bool,
) -> None:
    """AgentGroup attaches finish_task for task agents, typed delegates for chat agents, and plain tools for single_turn."""

    @tool()
    def ping() -> str:
        return "pong"

    coordinator = Agent(name="coordinator", mode="chat")
    worker = Agent(
        name="worker",
        mode="task",
        input_schema=_ResearchInput,
        output_schema=_ResearchOutput,
        tools=(ping,),
    )
    reviewer = Agent(name="reviewer", mode="single_turn", tools=(ping,))
    group = AgentGroup(name="team", agents=(coordinator, worker, reviewer), default_agent="coordinator")

    chat_tools = {t.name: t for t in group.get_agent_tools("coordinator")}
    assert set(chat_tools) == {TRANSFER_TOOL_NAME, "delegate_worker", "delegate_reviewer"}
    assert "topic" in chat_tools["delegate_worker"].input_schema["properties"]

    task_tools = {t.name: t for t in group.get_agent_tools("worker")}
    assert set(task_tools) == {"ping", FINISH_TASK_TOOL_NAME}
    assert task_tools[FINISH_TASK_TOOL_NAME].skip_summarization is True

    single_tools = group.get_agent_tools("reviewer")
    assert [t.name for t in single_tools] == ["ping"]

    finish_tool = build_finish_task_tool(worker)
    assert finish_tool.skip_summarization is True
    if expect_error:
        with pytest.raises(ToolArgumentError):
            await finish_tool.invoke(finish_args)
    else:
        results = await execute_tool_calls(
            {FINISH_TASK_TOOL_NAME: finish_tool},
            (ToolCall(id="call-finish", name=FINISH_TASK_TOOL_NAME, arguments=finish_args),),
        )
        assert len(results) == 1
        assert results[0].is_error is False
        assert results[0].skip_summarization is True
        assert results[0].output == finish_args
