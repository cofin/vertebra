"""Unit tests for RuntimeHook protocol, BaseRuntimeHook, and built-in hooks."""

import asyncio
import threading
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import msgspec
import pytest

from tests._support.http import DummyMockModel
from vertebra.agent.agents import Agent, AgentMessage
from vertebra.agent.classifiers.gate import ToolGateDecision
from vertebra.agent.classifiers.types import (
    BinaryAnswer,
    ClassifierInput,
    ClassifierResponse,
    Question,
    RefusalAnswer,
)
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult
from vertebra.agent.hooks import (
    BaseRuntimeHook,
    ClassifierToolGateHook,
    CompactionHook,
    ContextFilterHook,
    HookContext,
    ModelCallRequest,
    ModelCallResponse,
    ModelConsultTool,
    OutputScreeningHook,
    ReflectAndRetryHook,
    RuntimeHook,
    ToolCallIntegrityHook,
    ToolHookVerdict,
)
from vertebra.agent.providers.types import BinaryPart, TextPart
from vertebra.agent.runtime import AgentRuntime, AgentStreamFrame, ModelDelta, TurnRequest, TurnResponse
from vertebra.utils.serializers import decode_json


class _ClosableAdvisorModel(DummyMockModel):
    """Test double tracking stream calls, forwarded messages, and async close invocations."""

    def __init__(self, responses: Sequence[ModelDelta | list[ModelDelta]]) -> None:
        super().__init__(responses)
        self.recorded_messages: list[tuple[AgentMessage, ...]] = []
        self.closed_count: int = 0

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str = "",
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Record prompt messages before delegating to scripted stream deltas."""
        self.recorded_messages.append(tuple(messages))
        async for delta in super().stream_chat(messages, tools, system_instruction, context=context):
            yield delta

    async def aclose(self) -> None:
        """Record async provider close."""
        self.closed_count += 1


class _BatchedAdvisorProvider:
    """BatchedModelProvider test double yielding grouped deltas and tracking close."""

    def __init__(self, batches: Sequence[Sequence[ModelDelta]]) -> None:
        self._batches = list(batches)
        self.closed_count: int = 0

    async def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str = "",
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[Sequence[ModelDelta]]:
        """Yield scripted delta batches."""
        for batch in self._batches:
            yield batch

    async def aclose(self) -> None:
        """Record async provider close."""
        self.closed_count += 1


class _StubSafetyClassifier:
    """Classifier test double tracking classification call count and returning configured outcomes."""

    def __init__(self, outcome: ClassifierResponse | BaseException | bool) -> None:
        self.outcome = outcome
        self.call_count: int = 0
        self.recorded_inputs: list[ClassifierInput] = []

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse | bool:
        """Record classification request and return or raise configured outcome."""
        self.call_count += 1
        self.recorded_inputs.append(input)
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        return self.outcome


class _StubToolGate:
    """Gate test double recording evaluation arguments and returning configured outcomes."""

    def __init__(self, outcome: ToolGateDecision | str | BaseException) -> None:
        self.outcome = outcome
        self.calls: list[dict[str, Any]] = []

    async def evaluate(
        self,
        *,
        tool: str,
        args: Mapping[str, Any],
        context: Mapping[str, Any] | None = None,
    ) -> ToolGateDecision | str:
        """Record tool evaluation inputs and return or raise configured verdict."""
        self.calls.append({"tool": tool, "args": dict(args), "context": dict(context) if context is not None else None})
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        return self.outcome


def _make_ctx(*, turn_id: str = "turn-1", session_id: str = "sess-1", streaming: bool = False) -> HookContext:
    identity = CallerIdentity(user_id="alex", tenant_id="acme", auth_scheme="jwt")
    return HookContext(
        turn_id=turn_id,
        session_id=session_id,
        agent_name="primary",
        streaming=streaming,
        agent_context=AgentContext(identity=identity, session_id=session_id, turn_id=turn_id),
    )


def _dummy_tool(name: str = "lookup") -> Tool:
    async def lookup(query: str) -> str:
        return query

    return Tool(lookup, name=name, description="Lookup helper")


@pytest.mark.parametrize(
    ("method_name", "args"),
    [
        ("before_run", (TurnRequest(prompt="hi"),)),
        ("after_run", (TurnResponse(turn_id="turn-1", session_id="sess-1", agent_name="primary", text="ok"),)),
        ("on_run_error", (RuntimeError("boom"),)),
        ("before_model", (ModelCallRequest(messages=(), tools=(), system_instruction="sys"),)),
        ("after_model", (ModelCallResponse(text="ok"),)),
        ("on_model_error", (ValueError("bad"), ModelCallRequest(messages=(), tools=(), system_instruction="sys"))),
        ("before_tool", (ToolCall(id="c1", name="lookup"), None)),
        ("after_tool", (ToolCall(id="c1", name="lookup"), ToolResult(call_id="c1", name="lookup", output="ok"))),
        ("on_tool_error", (ToolCall(id="c1", name="lookup"), RuntimeError("fail"))),
        ("on_event", (AgentStreamFrame(turn_id="turn-1", event_type="delta", text="hi"),)),
    ],
    ids=[
        "before_run",
        "after_run",
        "on_run_error",
        "before_model",
        "after_model",
        "on_model_error",
        "before_tool",
        "after_tool",
        "on_tool_error",
        "on_event",
    ],
)
async def test_base_runtime_hook_satisfies_protocol(method_name: str, args: tuple[Any, ...]) -> None:
    """BaseRuntimeHook satisfies RuntimeHook protocol and every callback defaults to None."""
    hook = BaseRuntimeHook()
    ctx = _make_ctx()
    assert isinstance(hook, RuntimeHook)
    assert ctx.streaming is False
    callback = getattr(hook, method_name)
    assert callback(*args, ctx) is None
    await hook.aclose()


@pytest.mark.parametrize("bad_retries", [0, -1, True])
def test_reflect_and_retry_rejects_non_positive_max_retries(bad_retries: Any) -> None:
    """ReflectAndRetryHook validates max_retries as a positive integer."""
    with pytest.raises(ValueError):
        ReflectAndRetryHook(max_retries=bad_retries)


@pytest.mark.parametrize(
    ("mode", "error_obj"),
    [
        ("after_tool", ToolResult(call_id="c1", name="search", is_error=True, error="missing query")),
        ("on_tool_error", RuntimeError("connection reset")),
        ("on_model_error_value", ValueError("expected json object")),
        ("on_model_error_validation", msgspec.ValidationError("invalid field")),
        ("on_model_error_decode", msgspec.DecodeError("malformed json")),
    ],
    ids=[
        "after-tool-error",
        "on-tool-error",
        "model-value-error",
        "model-validation-error",
        "model-decode-error",
    ],
)
def test_reflect_and_retry_tool_and_model_errors(mode: str, error_obj: Any) -> None:
    """Tool errors and malformed model errors produce reflection up to max_retries then return None."""
    hook = ReflectAndRetryHook(max_retries=2)
    ctx = _make_ctx()
    call = ToolCall(id="c1", name="search", arguments={"q": "x"})
    req = ModelCallRequest(
        messages=(AgentMessage(role="user", content="answer"),),
        tools=(),
        system_instruction="sys",
    )

    if mode == "after_tool":
        res1 = hook.after_tool(call, error_obj, ctx)
        res2 = hook.after_tool(call, error_obj, ctx)
        res3 = hook.after_tool(call, error_obj, ctx)
        assert res1 is not None and res1.is_error and res1.error is not None
        assert res2 is not None and res2.is_error and res2.error is not None
        assert res3 is None
        parsed1 = decode_json(res1.error)
        parsed2 = decode_json(res2.error)
        assert parsed1["attempt"] == 1 and parsed1["max_retries"] == 2 and parsed1["error"] == "missing query"
        assert "guidance" in parsed1
        assert parsed2["attempt"] == 2
        ok_result = ToolResult(call_id="c2", name="search", output="done", is_error=False)
        assert hook.after_tool(call, ok_result, ctx) is None
        res_after_success = hook.after_tool(call, error_obj, ctx)
        assert res_after_success is not None and res_after_success.error is not None
        assert decode_json(res_after_success.error)["attempt"] == 1
    elif mode == "on_tool_error":
        res1 = hook.on_tool_error(call, error_obj, ctx)
        res2 = hook.on_tool_error(call, error_obj, ctx)
        res3 = hook.on_tool_error(call, error_obj, ctx)
        assert res1 is not None and res1.error is not None
        assert res2 is not None and res2.error is not None
        assert res3 is None
        assert decode_json(res1.error)["error"] == "connection reset"
        assert decode_json(res2.error)["attempt"] == 2
    else:
        upd1 = hook.on_model_error(error_obj, req, ctx)
        upd2 = hook.on_model_error(error_obj, req, ctx)
        upd3 = hook.on_model_error(error_obj, req, ctx)
        assert upd1 is not None and upd1.messages[-1].role == "user"
        assert "Attempt 1 of 2" in upd1.messages[-1].text_content
        assert upd2 is not None and "Attempt 2 of 2" in upd2.messages[-1].text_content
        assert upd3 is None
        assert hook.on_model_error(TimeoutError("network"), req, ctx) is None


@pytest.mark.parametrize("empty_key", ["", b""])
def test_tool_call_integrity_rejects_empty_secret(empty_key: str | bytes) -> None:
    """ToolCallIntegrityHook rejects empty string or bytes secret keys."""
    with pytest.raises(ValueError):
        ToolCallIntegrityHook(empty_key)


@pytest.mark.parametrize(
    ("case_name", "tamper_kind"),
    [
        ("valid-call", "none"),
        ("tampered-arguments", "args"),
        ("wrong-session-id", "session"),
        ("wrong-call-id", "call_id"),
        ("wrong-tool-name", "tool_name"),
        ("missing-signature", "missing_sig"),
        ("missing-state-map", "missing_map"),
    ],
    ids=[
        "valid-call",
        "tampered-arguments",
        "wrong-session-id",
        "wrong-call-id",
        "wrong-tool-name",
        "missing-signature",
        "missing-state-map",
    ],
)
def test_tool_call_integrity_sign_verify_and_fail_closed(case_name: str, tamper_kind: str) -> None:
    """Valid HMAC-SHA256 passes before_tool while missing or tampered metadata fails closed."""
    hook = ToolCallIntegrityHook("super-secret-signing-key")
    original_call = ToolCall(id="call-1", name="delete_item", arguments={"b": 2, "a": 1})
    ctx = _make_ctx(session_id="sess-signed")

    hook.after_model(ModelCallResponse(tool_calls=(original_call,)), ctx)
    sig = ctx.state[hook.metadata_key][original_call.id]
    assert hook.verify_call("sess-signed", original_call, sig) is True

    test_call = original_call
    test_ctx = ctx
    if tamper_kind == "args":
        test_call = ToolCall(id="call-1", name="delete_item", arguments={"b": 999, "a": 1})
    elif tamper_kind == "session":
        test_ctx = HookContext(
            turn_id="turn-1",
            session_id="sess-other",
            agent_name="primary",
            state=dict(ctx.state),
        )
    elif tamper_kind == "call_id":
        test_call = ToolCall(id="call-2", name="delete_item", arguments={"b": 2, "a": 1})
    elif tamper_kind == "tool_name":
        test_call = ToolCall(id="call-1", name="other_tool", arguments={"b": 2, "a": 1})
    elif tamper_kind == "missing_sig":
        ctx.state[hook.metadata_key] = {}
    elif tamper_kind == "missing_map":
        ctx.state.clear()

    verdict = hook.before_tool(test_call, _dummy_tool("delete_item"), test_ctx)
    if case_name == "valid-call":
        assert verdict is None
    else:
        assert verdict == ToolHookVerdict(action="block", reason="Tool call integrity verification failed")


@pytest.mark.parametrize(
    ("max_messages", "dynamic_context", "inject_dynamic", "expected_roles", "expect_changed"),
    [
        (
            4,
            {"env": "prod"},
            True,
            ("system", "assistant", "tool", "tool", "user"),
            True,
        ),
        (
            3,
            None,
            True,
            ("system",),
            True,
        ),
        (
            None,
            {"request_id": "req-9"},
            True,
            ("system", "user", "assistant", "tool", "tool", "user"),
            True,
        ),
        (
            None,
            {"request_id": "req-9"},
            False,
            ("system", "user", "assistant", "tool", "tool"),
            False,
        ),
    ],
    ids=[
        "pair-safe-trim-with-dynamic-context",
        "pair-safe-drops-whole-tool-batch",
        "dynamic-context-only",
        "disabled-dynamic-context-noop",
    ],
)
def test_context_filter_pair_safe_trim_and_dynamic_context(
    max_messages: int | None,
    dynamic_context: dict[str, Any] | None,
    inject_dynamic: bool,
    expected_roles: tuple[str, ...],
    expect_changed: bool,
) -> None:
    """Pair-safe pruning never strands orphaned tool records and leaves system_instruction untouched."""
    messages = (
        AgentMessage(role="system", content="Be concise."),
        AgentMessage(role="user", content="step 1"),
        AgentMessage(
            role="assistant",
            content="",
            tool_calls=(ToolCall(id="c1", name="t1"), ToolCall(id="c2", name="t2")),
        ),
        AgentMessage(role="tool", content="r1", name="t1", tool_call_id="c1"),
        AgentMessage(role="tool", content="r2", name="t2", tool_call_id="c2"),
    )
    req = ModelCallRequest(
        messages=messages,
        tools=(),
        system_instruction="Stable cache prefix",
        dynamic_context=dynamic_context,
    )
    hook = ContextFilterHook(max_messages=max_messages, inject_dynamic_context=inject_dynamic)
    updated = hook.before_model(req, _make_ctx())

    if not expect_changed:
        assert updated is None
        return

    assert updated is not None
    assert updated.system_instruction == "Stable cache prefix"
    assert tuple(m.role for m in updated.messages) == expected_roles
    if dynamic_context and inject_dynamic:
        assert "[Runtime Context]" in updated.messages[-1].text_content
        assert "prod" in updated.messages[-1].text_content or "req-9" in updated.messages[-1].text_content


@pytest.mark.parametrize(
    ("large_kind", "max_payload_bytes", "use_custom_compactor", "expect_trimmed"),
    [
        ("tool_result", 600, False, True),
        ("multimodal_binary", 600, False, True),
        ("small_under_budget", 50_000, False, False),
        ("custom_async_compactor", 600, True, True),
    ],
    ids=[
        "large-tool-result-triggers-trim",
        "large-binary-part-triggers-trim",
        "under-budget-noop",
        "custom-async-compactor",
    ],
)
async def test_compaction_hook_measures_serialized_tool_payload_bytes(
    large_kind: str,
    max_payload_bytes: int,
    use_custom_compactor: bool,
    expect_trimmed: bool,
) -> None:
    """Serialized JSON bytes including tool_result.output and BinaryPart trigger pair-safe compaction."""
    big_blob = "x" * 2048
    middle: tuple[AgentMessage, ...]
    if large_kind == "multimodal_binary":
        middle = (
            AgentMessage(
                role="user",
                content=(TextPart(text="img"), BinaryPart(data=big_blob.encode("ascii"), mime_type="text/plain")),
            ),
        )
    else:
        middle = (
            AgentMessage(role="assistant", content="", tool_calls=(ToolCall(id="c1", name="dump"),)),
            AgentMessage(
                role="tool",
                content="ok",
                name="dump",
                tool_call_id="c1",
                tool_result=ToolResult(call_id="c1", name="dump", output={"payload": big_blob}),
            ),
        )
    messages = (
        AgentMessage(role="system", content="sys"),
        AgentMessage(role="user", content="old"),
        *middle,
        AgentMessage(role="user", content="latest"),
    )

    async def custom_compact(msgs: Sequence[AgentMessage]) -> Sequence[AgentMessage]:
        return (msgs[0], msgs[-1])

    hook = CompactionHook(
        max_payload_bytes=max_payload_bytes,
        keep_recent_messages=8,
        compactor=custom_compact if use_custom_compactor else None,
    )
    req = ModelCallRequest(messages=messages, tools=(), system_instruction="sys")
    updated = await hook.before_model(req, _make_ctx())

    if not expect_trimmed:
        assert updated is None
        return

    assert updated is not None
    assert tuple(m.role for m in updated.messages) == ("system", "user")
    assert updated.messages[-1].text_content == "latest"


@pytest.mark.parametrize(
    ("mode", "screener_factory", "max_buffer_bytes", "expect_allowed", "expected_text"),
    [
        ("callable-bool-allow", lambda: lambda text, ctx: True, 1024, True, "hello world"),
        ("callable-bool-block", lambda: lambda text, ctx: False, 1024, False, "Blocked!"),
        ("callable-str-allow", lambda: lambda text, ctx: "allow", 1024, True, "hello world"),
        ("callable-str-block", lambda: lambda text, ctx: "block", 1024, False, "Blocked!"),
        (
            "classifier-allow",
            lambda: _StubSafetyClassifier(
                ClassifierResponse(answers={"safe": BinaryAnswer(probability=0.95, confidence=0.95)})
            ),
            1024,
            True,
            "hello world",
        ),
        (
            "classifier-block",
            lambda: _StubSafetyClassifier(
                ClassifierResponse(answers={"safe": BinaryAnswer(probability=0.1, confidence=0.9)})
            ),
            1024,
            False,
            "Blocked!",
        ),
        (
            "classifier-refusal",
            lambda: _StubSafetyClassifier(ClassifierResponse(answers={"safe": RefusalAnswer(reason="refused")})),
            1024,
            False,
            "Blocked!",
        ),
        (
            "classifier-exception",
            lambda: _StubSafetyClassifier(RuntimeError("classifier down")),
            1024,
            False,
            "Blocked!",
        ),
        ("buffer-overflow", lambda: lambda text, ctx: True, 5, False, "Blocked!"),
    ],
    ids=[
        "callable-bool-allow",
        "callable-bool-block",
        "callable-str-allow",
        "callable-str-block",
        "classifier-allow",
        "classifier-block",
        "classifier-refusal",
        "classifier-exception",
        "buffer-overflow",
    ],
)
async def test_output_screening_hook_buffers_flushes_and_replaces(
    mode: str,
    screener_factory: Callable[[], _StubSafetyClassifier | Callable[[str, HookContext], bool | str]],
    max_buffer_bytes: int,
    expect_allowed: bool,
    expected_text: str,
) -> None:
    """OutputScreeningHook screens once in after_run, replaces blocked messages, and reuses verdict in on_event."""
    call_counter = {"count": 0}
    raw_screener = screener_factory()

    if isinstance(raw_screener, _StubSafetyClassifier):
        screener: Any = raw_screener
    else:

        async def counted_screener(text: str, ctx: HookContext) -> bool | str:
            call_counter["count"] += 1
            return raw_screener(text, ctx)

        screener = counted_screener

    hook = OutputScreeningHook(screener, refusal_text="Blocked!", max_buffer_bytes=max_buffer_bytes)
    ctx = _make_ctx(turn_id="turn-stream", streaming=True)

    d1 = AgentStreamFrame(turn_id="turn-stream", event_type="delta", agent_name="primary", text="hello ")
    d2 = AgentStreamFrame(turn_id="turn-stream", event_type="delta", agent_name="primary", text="world")
    tool_frame = AgentStreamFrame(turn_id="turn-stream", event_type="tool_call", agent_name="primary", tool_name="x")
    done_frame = AgentStreamFrame(turn_id="turn-stream", event_type="done", agent_name="primary")

    assert await hook.on_event(d1, ctx) == ()
    assert await hook.on_event(tool_frame, ctx) is None
    assert await hook.on_event(d2, ctx) == ()

    response = TurnResponse(
        turn_id="turn-stream",
        session_id="sess-1",
        agent_name="primary",
        text="hello world",
        messages=(
            AgentMessage(role="user", content="hi"),
            AgentMessage(role="assistant", content="hello world"),
        ),
    )
    screened_response = await hook.after_run(response, ctx)
    emitted = await hook.on_event(done_frame, ctx)
    assert isinstance(emitted, tuple)

    expected_calls = 0 if mode == "buffer-overflow" else 1
    if isinstance(raw_screener, _StubSafetyClassifier):
        assert raw_screener.call_count == expected_calls
    else:
        assert call_counter["count"] == expected_calls

    if expect_allowed:
        assert screened_response is None
        assert tuple(f.event_type for f in emitted) == ("delta", "delta", "screening_flush", "done")
        assert emitted[0].text == "hello "
        assert emitted[1].text == "world"
    else:
        assert screened_response is not None
        assert screened_response.text == expected_text
        assert screened_response.messages[-1].text_content == expected_text
        assert tuple(f.event_type for f in emitted) == ("screening_replaced", "done")
        assert emitted[0].text == expected_text


async def test_output_screening_hook_standalone_on_event_and_cancellation() -> None:
    """Standalone on_event screens inline when after_run was skipped and propagates CancelledError."""
    hook = OutputScreeningHook(lambda text, ctx: "bad" not in text, refusal_text="Denied")
    ctx = _make_ctx(turn_id="standalone", streaming=True)
    d1 = AgentStreamFrame(turn_id="standalone", event_type="delta", agent_name="primary", text="bad content")
    done = AgentStreamFrame(turn_id="standalone", event_type="done", agent_name="primary")
    assert await hook.on_event(d1, ctx) == ()
    emitted = await hook.on_event(done, ctx)
    assert isinstance(emitted, tuple)
    assert tuple(f.event_type for f in emitted) == ("screening_replaced", "done")
    assert emitted[0].text == "Denied"

    cancel_hook = OutputScreeningHook(_StubSafetyClassifier(asyncio.CancelledError()))
    with pytest.raises(asyncio.CancelledError):
        await cancel_hook.after_run(
            TurnResponse(turn_id="c", session_id="s", agent_name="a", text="x"),
            _make_ctx(turn_id="c"),
        )


@pytest.mark.parametrize("use_batched", [False, True], ids=["stream-provider", "batched-provider"])
async def test_model_consult_tool_bounds_context_and_budget(use_batched: bool) -> None:
    """ModelConsultTool truncates context, enforces max_consultations, and closes advisor provider."""
    provider: Any = (
        _BatchedAdvisorProvider(
            [[ModelDelta(event_type="delta", text="Use "), ModelDelta(event_type="delta", text="TLS")]]
        )
        if use_batched
        else _ClosableAdvisorModel(
            [
                [ModelDelta(event_type="delta", text="Advice 1")],
                [ModelDelta(event_type="delta", text="Advice 2")],
            ]
        )
    )
    consult_tool_wrapper = ModelConsultTool(
        provider,
        name="consult_architect",
        system_instruction="Be thorough.",
        max_consultations=2,
        max_context_chars=10,
    )
    tool = consult_tool_wrapper.as_tool()
    assert tool.name == "consult_architect"

    res1 = await tool.invoke({"question": "Which protocol?", "context": "0123456789EXTRA"})
    assert res1["consultations_used"] == 1
    assert res1["consultations_remaining"] == 1
    assert res1["advice"] == ("Use TLS" if use_batched else "Advice 1")

    if not use_batched:
        sent_text = provider.recorded_messages[0][0].text_content
        assert "0123456789" in sent_text
        assert "EXTRA" not in sent_text

    res2 = await tool.invoke({"question": "Follow up?"})
    assert res2["consultations_used"] == 2
    assert res2["consultations_remaining"] == 0

    res3 = await tool.invoke({"question": "Over budget?"})
    assert res3["consultations_used"] == 2
    assert res3["consultations_remaining"] == 0
    assert res3["budget_exhausted"] is True
    assert "exhausted" in res3["advice"].lower()

    await consult_tool_wrapper.aclose()
    assert provider.closed_count == 1


@pytest.mark.parametrize(
    ("outcome", "expected_action", "expected_reason_substr"),
    [
        (ToolGateDecision(action="allow", reason="Safe read", confidence=0.95), "allow", ""),
        (ToolGateDecision(action="confirm", reason="Needs approval", confidence=0.8), "confirm", "Needs approval"),
        (ToolGateDecision(action="block", reason="Dangerous command", confidence=0.9), "block", "Dangerous command"),
        ("allow", "allow", ""),
        ("confirm", "confirm", "Confirmation required"),
        ("unknown_label", "block", "Unknown tool gate verdict"),
        (RuntimeError("classifier timeout"), "block", "classifier timeout"),
    ],
    ids=[
        "decision-allow",
        "decision-confirm",
        "decision-block",
        "str-allow",
        "str-confirm",
        "unknown-label-fails-closed",
        "exception-fails-closed",
    ],
)
async def test_classifier_tool_gate_hook_verdicts_and_fail_closed(
    outcome: ToolGateDecision | str | BaseException,
    expected_action: str,
    expected_reason_substr: str,
) -> None:
    """ClassifierToolGateHook maps gate verdicts and fails closed on unknown values or exceptions."""
    gate = _StubToolGate(outcome)
    hook = ClassifierToolGateHook(gate)
    ctx = _make_ctx(turn_id="turn-gate", session_id="sess-gate")
    call = ToolCall(id="call-g1", name="run_sql", arguments={"sql": "SELECT 1"})

    verdict = await hook.before_tool(call, _dummy_tool("run_sql"), ctx)
    assert verdict.action == expected_action
    assert expected_reason_substr in verdict.reason
    assert len(gate.calls) == 1
    assert gate.calls[0]["tool"] == "run_sql"
    assert gate.calls[0]["args"] == {"sql": "SELECT 1"}
    assert gate.calls[0]["context"] == {
        "turn_id": "turn-gate",
        "session_id": "sess-gate",
        "agent_name": "primary",
        "owner": "acme:alex",
    }


async def test_classifier_tool_gate_hook_propagates_cancelled_error() -> None:
    """ClassifierToolGateHook never swallows asyncio.CancelledError."""
    hook = ClassifierToolGateHook(_StubToolGate(asyncio.CancelledError()))
    call = ToolCall(id="call-cancel", name="run_sql", arguments={})
    with pytest.raises(asyncio.CancelledError):
        await hook.before_tool(call, None, _make_ctx())


async def test_model_consult_tool_scopes_budget_per_turn() -> None:
    """ModelConsultTool resets consultation budget across distinct AgentRuntime turns."""
    recorded_questions: list[str] = []

    class _RecordingAdvisor:
        model = "advisor"
        replay_key = "advisor"

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str = "",
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            recorded_questions.append(messages[-1].text_content)
            yield ModelDelta(event_type="delta", text=f"advice-{len(recorded_questions)}")

    consult_wrapper = ModelConsultTool(_RecordingAdvisor(), max_consultations=1)
    consult_tool = consult_wrapper.as_tool()
    main_model = DummyMockModel(
        [
            [
                ModelDelta(
                    event_type="tool_call", call_id="c1", tool_name="consult_advisor", arguments={"question": "q1"}
                )
            ],
            [ModelDelta(event_type="delta", text="turn-1-done")],
            [
                ModelDelta(
                    event_type="tool_call", call_id="c2", tool_name="consult_advisor", arguments={"question": "q2"}
                )
            ],
            [ModelDelta(event_type="delta", text="turn-2-done")],
        ]
    )
    runtime = AgentRuntime(agent=Agent(name="worker", tools=(consult_tool,)), model_provider=main_model)
    try:
        resp1 = await runtime.run_turn(TurnRequest(prompt="first"))
        resp2 = await runtime.run_turn(TurnRequest(prompt="second"))
        assert resp1.text == "turn-1-done"
        assert resp2.text == "turn-2-done"
        assert len(recorded_questions) == 2
    finally:
        await consult_wrapper.aclose()


def test_model_consult_tool_scoped_counts_thread_safe() -> None:
    """Concurrent threads calling ModelConsultTool._try_consume stay race-free and enforce shared-key budgets."""
    consult = ModelConsultTool(cast("Any", object()), max_consultations=100)
    barrier = threading.Barrier(4, timeout=5.0)

    def _worker(worker_idx: int) -> None:
        barrier.wait(timeout=5.0)
        for idx in range(50):
            ctx = AgentContext(turn_id=f"turn-{worker_idx}-{idx}")
            assert consult._try_consume(ctx) == (True, 1)

    with ThreadPoolExecutor(max_workers=4) as pool:
        for fut in [pool.submit(_worker, idx) for idx in range(4)]:
            fut.result(timeout=5.0)

    shared_consult = ModelConsultTool(cast("Any", object()), max_consultations=3)
    shared_ctx = AgentContext(turn_id="shared-turn")
    shared_barrier = threading.Barrier(8, timeout=5.0)

    def _compete(_idx: int) -> tuple[bool, int]:
        shared_barrier.wait(timeout=5.0)
        return shared_consult._try_consume(shared_ctx)

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(_compete, range(8), timeout=5.0))

    allowed = sorted(used for ok, used in outcomes if ok)
    denied = [used for ok, used in outcomes if not ok]
    assert allowed == [1, 2, 3]
    assert denied == [3, 3, 3, 3, 3]
