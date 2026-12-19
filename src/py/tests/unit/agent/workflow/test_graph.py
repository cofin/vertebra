"""Unit tests for clean-break workflow graph definitions, validation, and node primitives."""

import threading
from collections.abc import Mapping
from typing import Any, cast

import msgspec
import pytest

from vertebra.agent.classifiers.types import (
    Binary,
    BinaryAnswer,
    Choice,
    ChoiceAnswer,
    ClassifierInput,
    ClassifierResponse,
    Question,
    RefusalAnswer,
    Score,
    ScoreAnswer,
)
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.guards import PermissionDeniedError, RequireRoles
from vertebra.agent.core.schema import Tool
from vertebra.agent.workflow.graph import (
    DEFAULT_ROUTE,
    DynamicRunRecord,
    Edge,
    Node,
    PendingInterrupt,
    RequestInput,
    RetryConfig,
    RouteKey,
    RouteResult,
    Workflow,
    WorkflowCheckpoint,
    WorkflowContext,
    WorkflowLiveState,
    route_token,
)
from vertebra.agent.workflow.nodes import (
    ClassifierNode,
    FunctionNode,
    JoinNode,
    ToolNode,
    node,
)


class _StubClassifier:
    """Deterministic test double implementing the ``Classifier`` protocol."""

    def __init__(self, response: ClassifierResponse) -> None:
        self.response = response
        self.calls: list[tuple[ClassifierInput, dict[str, Question]]] = []

    async def classify(
        self,
        *,
        input: ClassifierInput,
        questions: Mapping[str, Question],
    ) -> ClassifierResponse:
        self.calls.append((input, dict(questions)))
        return self.response


def _noop_sync(ctx: WorkflowContext) -> str:
    return ctx.run_id


def _make_invalid_workflows() -> list[tuple[str, Any, str]]:
    n1 = FunctionNode(_noop_sync, name="step_a")
    n2 = FunctionNode(_noop_sync, name="step_b")
    dup_n1 = FunctionNode(_noop_sync, name="step_a")
    clf = _StubClassifier(ClassifierResponse(answers={"q": ChoiceAnswer(choice="yes")}))
    clf_node = ClassifierNode(
        "router",
        classifier=clf,
        questions=Choice(instructions="Pick", choices=("yes", "no")),
        routes=("yes", "no"),
    )
    clf_with_default = ClassifierNode(
        "router_default",
        classifier=clf,
        questions=Choice(instructions="Pick", choices=("yes", "no")),
        routes=("yes", DEFAULT_ROUTE),
    )

    return [
        ("empty_name", lambda: Workflow("", nodes=(n1,)), "name must not be empty"),
        ("blank_name", lambda: Workflow("   ", nodes=(n1,)), "name must not be empty"),
        ("empty_graph", lambda: Workflow("empty", ()), "at least one node"),
        ("duplicate_node", lambda: Workflow("dup", nodes=(n1, dup_n1)), "duplicate distinct nodes"),
        ("unknown_source", lambda: Workflow("bad_src", (Edge(source="ghost", target=n1),)), "unknown source"),
        ("unknown_target", lambda: Workflow("bad_tgt", (Edge(source=n1, target="ghost"),)), "unknown target"),
        ("unknown_start", lambda: Workflow("bad_start", nodes=(n1,), start="ghost"), "unknown node"),
        (
            "duplicate_default_route",
            lambda: Workflow(
                "dup_def",
                (
                    Edge(source=n1, target=n2, route=DEFAULT_ROUTE),
                    Edge(source=n1, target=FunctionNode(_noop_sync, name="step_c"), route=DEFAULT_ROUTE),
                ),
            ),
            "duplicate DEFAULT_ROUTE",
        ),
        (
            "duplicate_default_in_seq",
            lambda: Workflow(
                "dup_def_seq",
                (Edge(source=n1, target=n2, route=(DEFAULT_ROUTE, DEFAULT_ROUTE)),),
            ),
            "duplicate DEFAULT_ROUTE",
        ),
        (
            "missing_start_all_nonzero_indegree",
            lambda: Workflow(
                "no_start",
                (
                    Edge(source=n1, target=n2, route="next"),
                    Edge(source=n2, target=n1, route="retry"),
                ),
            ),
            "no zero-indegree start nodes",
        ),
        (
            "unconditional_cycle",
            lambda: Workflow(
                "cycle",
                (
                    Edge(source=n1, target=n2),
                    Edge(source=n2, target=n1),
                ),
                start="step_a",
            ),
            "unconditional cycle",
        ),
        (
            "unconditional_self_loop",
            lambda: Workflow("self_cycle", (Edge(source=n1, target=n1),), start="step_a"),
            "unconditional cycle",
        ),
        (
            "classifier_missing_route_edge",
            lambda: Workflow("clf_missing", (Edge(source=clf_node, target=n1, route="yes"),)),
            "declared routes do not match",
        ),
        (
            "classifier_extra_undeclared_route_edge",
            lambda: Workflow(
                "clf_extra",
                (
                    Edge(source=clf_node, target=n1, route="yes"),
                    Edge(source=clf_node, target=n2, route="no"),
                    Edge(source=clf_node, target=FunctionNode(_noop_sync, name="step_c"), route="maybe"),
                ),
            ),
            "declared routes do not match",
        ),
        (
            "classifier_declared_default_missing",
            lambda: Workflow("clf_def_missing", (Edge(source=clf_with_default, target=n1, route="yes"),)),
            "declared routes do not match",
        ),
        ("bad_max_concurrency_zero", lambda: Workflow("bad_conc", nodes=(n1,), max_concurrency=0), "positive integer"),
        (
            "bad_max_concurrency_bool",
            lambda: Workflow("bad_conc_bool", nodes=(n1,), max_concurrency=True),
            "positive integer",
        ),
        ("bad_max_node_visits", lambda: Workflow("bad_visits", nodes=(n1,), max_node_visits=0), "positive integer"),
    ]


@pytest.mark.parametrize(
    ("case_name", "factory", "expected_match"),
    _make_invalid_workflows(),
    ids=[case[0] for case in _make_invalid_workflows()],
)
def test_workflow_construction_rejects_invalid_graphs(
    case_name: str,
    factory: Any,
    expected_match: str,
) -> None:
    """Workflow construction validates names, nodes, edges, start roots, cycles, and classifier routes."""
    _ = case_name
    with pytest.raises(ValueError, match=expected_match):
        factory()


def test_workflow_allows_routed_cycle_and_nested_workflow_node() -> None:
    """Routed cycles with explicit start and nested Workflow nodes validate and satisfy Node."""
    sub_entry = FunctionNode(_noop_sync, name="sub_step")
    child_retry = RetryConfig(max_attempts=2)
    child_wf = Workflow("child_flow", nodes=(sub_entry,), retry_config=child_retry)

    entry = FunctionNode(_noop_sync, name="entry")
    check = FunctionNode(_noop_sync, name="check")
    parent_wf = Workflow(
        "parent_flow",
        (
            Edge(source=entry, target=check),
            Edge(source=check, target=entry, route="retry"),
            Edge(source=check, target=child_wf, route="done"),
        ),
        start=entry,
    )

    assert isinstance(child_wf, Node)
    assert child_wf.rerun_on_resume is True
    assert child_wf.parallel_worker is False
    assert child_wf.max_parallel_workers is None
    assert child_wf.timeout_seconds is None
    assert child_wf.retry_config == child_retry
    assert parent_wf.start_nodes == ("entry",)
    assert "child_flow" in parent_wf.nodes
    assert len(parent_wf.outgoing_edges("check")) == 2
    assert len(parent_wf.incoming_edges("child_flow")) == 1


def test_workflow_classifier_allows_extra_default_route_fallback() -> None:
    """ClassifierNode with explicit routes allows an additional DEFAULT_ROUTE fallback edge."""
    clf = _StubClassifier(ClassifierResponse(answers={"q": ChoiceAnswer(choice="yes")}))
    router = ClassifierNode(
        "router",
        classifier=clf,
        questions=Choice(instructions="Pick", choices=("yes", "no")),
        routes=("yes", "no"),
    )
    yes_node = FunctionNode(_noop_sync, name="yes_branch")
    no_node = FunctionNode(_noop_sync, name="no_branch")
    fallback = FunctionNode(_noop_sync, name="fallback")

    wf = Workflow(
        "clf_fallback",
        (
            Edge(source=router, target=yes_node, route="yes"),
            Edge(source=router, target=no_node, route="no"),
            Edge(source=router, target=fallback, route=DEFAULT_ROUTE),
        ),
    )

    assert wf.start_nodes == ("router",)


@pytest.mark.anyio
async def test_nested_workflow_run_and_ctx_run_node_guards() -> None:
    """Calling Workflow.run or ctx.run_node outside an active engine raises RuntimeError, else delegates."""
    child = Workflow("nested", nodes=(FunctionNode(_noop_sync, name="leaf"),))
    ctx = WorkflowContext("run-1", "parent")

    with pytest.raises(RuntimeError, match="outside an active WorkflowEngine"):
        await child.run(ctx, "payload")

    with pytest.raises(RuntimeError, match="outside an active WorkflowEngine"):
        await ctx.run_node("leaf", "payload")

    recorded: list[tuple[Any, Any]] = []

    async def fake_wf_runner(wf: Workflow, active_ctx: WorkflowContext, node_input: Any) -> str:
        recorded.append((wf.name, node_input))
        return f"ran:{wf.name}:{node_input}"

    async def fake_node_runner(
        target: str | Node,
        node_input: Any = None,
        *,
        run_id: str | None = None,
        use_as_output: bool = False,
        use_sub_branch: bool = False,
    ) -> dict[str, Any]:
        return {
            "target": target,
            "node_input": node_input,
            "run_id": run_id,
            "use_as_output": use_as_output,
            "use_sub_branch": use_sub_branch,
        }

    ctx._workflow_runner = fake_wf_runner
    ctx._node_runner = fake_node_runner

    assert await child.run(ctx, 42) == "ran:nested:42"
    assert recorded == [("nested", 42)]
    assert await ctx.run_node("leaf", "hi", run_id="c1", use_as_output=True, use_sub_branch=True) == {
        "target": "leaf",
        "node_input": "hi",
        "run_id": "c1",
        "use_as_output": True,
        "use_sub_branch": True,
    }


@pytest.mark.anyio
@pytest.mark.parametrize(
    (
        "questions_factory",
        "response",
        "kwargs",
        "node_input",
        "expected_route",
        "expected_state_key",
    ),
    [
        (
            lambda: Choice(instructions="Pick intent", choices=("billing", "support")),
            ClassifierResponse(answers={"intent": ChoiceAnswer(choice="billing", confidence=0.95)}),
            {},
            {"text": "refund please"},
            "billing",
            "intent_classification",
        ),
        (
            lambda: {
                "sentiment": Binary(instructions="Is positive?"),
                "topic": Choice(instructions="Pick topic", choices=("sales", "ops")),
            },
            ClassifierResponse(
                answers={
                    "sentiment": BinaryAnswer(probability=0.9),
                    "topic": ChoiceAnswer(choice="sales", confidence=0.92),
                }
            ),
            {"route_question": "topic", "answer_key": "custom_key"},
            "buy license",
            "sales",
            "custom_key",
        ),
        (
            lambda: lambda ctx: Choice(instructions="Dynamic", choices=(str(ctx.get("a")), "other")),
            ClassifierResponse(answers={"intent": ChoiceAnswer(choice="alpha", confidence=0.8)}),
            {"input_fn": lambda ctx, inp: f"{ctx.get('a')}:{inp}"},
            "payload",
            "alpha",
            "intent_classification",
        ),
        (
            lambda: {
                "q1": Binary(instructions="First"),
                "q2": Binary(instructions="Second"),
            },
            ClassifierResponse(
                answers={
                    "q1": BinaryAnswer(probability=0.8),
                    "q2": BinaryAnswer(probability=0.2),
                }
            ),
            {"route_fn": lambda resp: "both" if resp.answers["q1"].value and resp.answers["q2"].value else "partial"},
            123,
            "partial",
            "intent_classification",
        ),
        (
            lambda: Choice(instructions="Pick", choices=("a", "b")),
            ClassifierResponse(answers={"intent": ChoiceAnswer(choice="a", confidence=0.45)}),
            {"threshold": 0.7},
            "low conf",
            DEFAULT_ROUTE,
            "intent_classification",
        ),
        (
            lambda: Choice(instructions="Pick", choices=("a", "b")),
            ClassifierResponse(answers={"intent": ChoiceAnswer(choice="a")}),
            {"threshold": 0.7},
            "missing conf",
            DEFAULT_ROUTE,
            "intent_classification",
        ),
        (
            lambda: Choice(instructions="Pick", choices=("a", "b")),
            ClassifierResponse(answers={"intent": RefusalAnswer(reason="unsafe", code="refusal")}),
            {},
            "refused",
            DEFAULT_ROUTE,
            "intent_classification",
        ),
        (
            lambda: Choice(instructions="Pick", choices=("a", "b")),
            ClassifierResponse(answers={}),
            {},
            "missing answer",
            DEFAULT_ROUTE,
            "intent_classification",
        ),
        (
            lambda: Binary(instructions="Approve?"),
            ClassifierResponse(answers={"intent": BinaryAnswer(probability=0.65)}),
            {"threshold": 0.75},
            "binary thresh",
            False,
            "intent_classification",
        ),
        (
            lambda: Score(instructions="Rate", levels=("low", "mid", "high")),
            ClassifierResponse(answers={"intent": ScoreAnswer(score=2.0)}),
            {"threshold": 1.5},
            "score thresh",
            True,
            "intent_classification",
        ),
        (
            lambda: Score(instructions="Rate", levels=("low", "mid", "high")),
            ClassifierResponse(answers={"intent": ScoreAnswer(score=2.0)}),
            {},
            "score int",
            2,
            "intent_classification",
        ),
    ],
    ids=[
        "single-choice",
        "batched-route-question",
        "dynamic-questions-and-input-fn",
        "route-fn-override",
        "choice-sub-threshold-confidence",
        "choice-missing-confidence-with-threshold",
        "refusal-answer",
        "missing-answer-key",
        "binary-threshold",
        "score-threshold",
        "score-integer-without-threshold",
    ],
)
async def test_classifier_node_routing_and_passthrough(
    questions_factory: Any,
    response: ClassifierResponse,
    kwargs: dict[str, Any],
    node_input: Any,
    expected_route: RouteKey,
    expected_state_key: str,
) -> None:
    """ClassifierNode stores ClassifierResponse, picks the expected route, and preserves node_input."""
    classifier = _StubClassifier(response)
    clf_node = ClassifierNode(
        "intent",
        classifier=classifier,
        questions=questions_factory(),
        **kwargs,
    )
    ctx = WorkflowContext("run-clf", "wf", state={"a": "alpha"})

    result = await clf_node.run(ctx, node_input)

    assert isinstance(result, RouteResult)
    assert route_token(result.route) == route_token(expected_route)
    assert result.output is node_input
    assert ctx.state[expected_state_key] is response
    assert len(classifier.calls) == 1


@pytest.mark.anyio
async def test_classifier_node_validation_and_fractional_score_errors() -> None:
    """ClassifierNode rejects ambiguous multi-question configs and fractional scores without threshold/route_fn."""
    clf = _StubClassifier(ClassifierResponse(answers={"score_node": ScoreAnswer(score=1.5)}))
    multi_q = {
        "q1": Binary(instructions="First"),
        "q2": Binary(instructions="Second"),
    }

    with pytest.raises(ValueError, match="requires route_question or route_fn"):
        ClassifierNode("multi", classifier=clf, questions=multi_q)

    with pytest.raises(ValueError, match="not present in questions"):
        ClassifierNode("multi", classifier=clf, questions=multi_q, route_question="missing")

    dynamic_bad = ClassifierNode("dyn_bad", classifier=clf, questions=lambda ctx: multi_q)
    with pytest.raises(ValueError, match="requires route_question or route_fn"):
        await dynamic_bad.run(WorkflowContext("r", "w"), "hi")

    fractional_node = ClassifierNode(
        "score_node",
        classifier=clf,
        questions=Score(instructions="Rate", levels=("low", "mid", "high")),
    )
    with pytest.raises(ValueError, match="fractional score"):
        await fractional_node.run(WorkflowContext("r", "w"), "hi")


@pytest.mark.anyio
async def test_function_node_decorator_arity_captured_defaults_and_thread_offload() -> None:
    """@node supports bare/parameterized forms, preserves captured defaults, and offloads sync functions."""
    loop_thread_id = threading.get_ident()
    observed_threads: list[int] = []

    @node
    def single_arg(ctx: WorkflowContext) -> str:
        observed_threads.append(threading.get_ident())
        return f"single:{ctx.run_id}"

    @node(
        name="custom_async",
        rerun_on_resume=True,
        parallel_worker=True,
        max_parallel_workers=3,
        retry_config=RetryConfig(max_attempts=2),
        timeout_seconds=5.0,
        description="Processes payload",
    )
    async def two_arg(ctx: WorkflowContext, payload: Any) -> tuple[str, Any]:
        observed_threads.append(threading.get_ident())
        return (ctx.run_id, payload)

    captured_default = FunctionNode(lambda ctx, *, captured="kept": f"{ctx.run_id}:{captured}", name="captured")
    optional_input = FunctionNode(lambda ctx, payload="fallback": f"{ctx.run_id}:{payload}", name="optional")
    varargs_input = FunctionNode(lambda ctx, *args: f"{ctx.run_id}:{args}", name="varargs")

    ctx = WorkflowContext("run-fn", "wf")
    assert single_arg.name == "single_arg"
    assert two_arg.name == "custom_async"
    assert two_arg.rerun_on_resume is True
    assert two_arg.parallel_worker is True
    assert two_arg.max_parallel_workers == 3
    assert two_arg.timeout_seconds == 5.0
    assert two_arg.description == "Processes payload"

    assert await single_arg.run(ctx, "ignored") == "single:run-fn"
    assert observed_threads[0] != loop_thread_id
    assert await two_arg.run(ctx, {"k": 1}) == ("run-fn", {"k": 1})
    assert observed_threads[1] == loop_thread_id
    assert await captured_default.run(ctx, "should_not_override") == "run-fn:kept"
    assert await optional_input.run(ctx, "incoming") == "run-fn:incoming"
    assert await varargs_input.run(ctx, "incoming") == "run-fn:('incoming',)"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("reducer", "arrivals", "expected"),
    [
        (None, {"a": 1, "b": 2}, {"a": 1, "b": 2}),
        (lambda items, ctx: sum(items.values()), {"a": 10, "b": 15}, 25),
    ],
    ids=["default-dict-copy", "custom-reducer"],
)
async def test_join_node_default_and_reducer(
    reducer: Any,
    arrivals: dict[str, int],
    expected: Any,
) -> None:
    """JoinNode returns a shallow dict copy by default or awaits custom reducer output."""
    join = JoinNode("merge", mode="all", reducer=reducer)
    ctx = WorkflowContext("run-join", "wf")
    outcome = await join.run(ctx, arrivals)
    assert outcome == expected
    if reducer is None:
        assert outcome is not arrivals


@pytest.mark.anyio
async def test_tool_node_invokes_tool_with_guards_and_rejects_non_mapping_args() -> None:
    """ToolNode runs Tool.invoke with agent_context guards and rejects non-mapping args before invocation."""
    invoked: list[tuple[int, str | None]] = []

    async def multiply(value: int, context: AgentContext) -> int:
        invoked.append((value, context.identity.user_id))
        return value * 2

    guarded_tool = Tool(multiply, name="multiply", guards=(RequireRoles("admin"),))
    tool_node = ToolNode(guarded_tool, input_mapper=lambda ctx, inp: {"value": int(inp)})

    admin_ctx = WorkflowContext(
        "run-tool",
        "wf",
        agent_context=AgentContext(identity=CallerIdentity(user_id="alice", roles=("admin",))),
    )
    assert await tool_node.run(admin_ctx, 7) == 14
    assert invoked == [(7, "alice")]

    user_ctx = WorkflowContext(
        "run-tool-denied",
        "wf",
        agent_context=AgentContext(identity=CallerIdentity(user_id="bob", roles=("viewer",))),
    )
    with pytest.raises(PermissionDeniedError):
        await tool_node.run(user_ctx, 7)
    assert invoked == [(7, "alice")]

    direct_node = ToolNode(guarded_tool, name="direct_tool")
    with pytest.raises(TypeError, match="requires mapping tool arguments"):
        await direct_node.run(admin_ctx, "not-a-mapping")
    assert invoked == [(7, "alice")]


@pytest.mark.parametrize(
    ("left", "right", "should_equal"),
    [
        (True, 1, False),
        (False, 0, False),
        ("1", 1, False),
        (True, True, True),
        (1, 1, True),
        (DEFAULT_ROUTE, DEFAULT_ROUTE, True),
    ],
)
def test_route_token_distinguishes_bool_and_int(left: RouteKey, right: RouteKey, should_equal: bool) -> None:
    """route_token prevents bool True/False from colliding with int 1/0."""
    assert (route_token(left) == route_token(right)) is should_equal


@pytest.mark.parametrize(
    ("edge", "expected_keys"),
    [
        (Edge(source="a", target="b"), None),
        (Edge(source="a", target="b", route="ok"), ("ok",)),
        (Edge(source="a", target="b", route=True), (True,)),
        (Edge(source="a", target="b", route=["x", 1]), ("x", 1)),
    ],
)
def test_edge_route_keys_normalization(edge: Edge, expected_keys: tuple[RouteKey, ...] | None) -> None:
    """Edge.route_keys normalizes scalars into 1-tuples and preserves multi-route tuples."""
    assert edge.route_keys() == expected_keys


@pytest.mark.parametrize(
    "bad_factory",
    [
        lambda: Edge(source="a", target="b", route=()),
        lambda: Edge(source="a", target="b", route=[]),
        lambda: Edge(source="a", target="b", route=b"abc"),
        lambda: RequestInput(interrupt_id=""),
        lambda: RequestInput(interrupt_id="   "),
        lambda: RetryConfig(max_attempts=0),
        lambda: RetryConfig(max_attempts=True),
        lambda: RetryConfig(initial_delay=-0.1),
        lambda: RetryConfig(max_delay=float("inf")),
        lambda: RetryConfig(backoff_multiplier=0.5),
        lambda: RouteResult(route=cast("Any", 1.5)),
    ],
)
def test_graph_value_object_validation(bad_factory: Any) -> None:
    """Edge, RequestInput, RetryConfig, and RouteResult reject invalid configurations."""
    with pytest.raises((ValueError, TypeError)):
        bad_factory()


@pytest.mark.parametrize(
    ("struct_type", "expected_gc"),
    [
        (RetryConfig, True),
        (RequestInput, True),
        (PendingInterrupt, True),
        (DynamicRunRecord, True),
        (RouteResult, True),
        (Edge, True),
        (WorkflowCheckpoint, True),
    ],
)
def test_graph_struct_gc_configuration(struct_type: type[msgspec.Struct], expected_gc: bool) -> None:
    """Container and callable graph structs keep GC enabled."""
    assert struct_type.__struct_config__.gc is expected_gc


def test_workflow_live_state_and_checkpoint_roundtrip() -> None:
    """WorkflowLiveState exposes new graph fields and WorkflowCheckpoint round-trips extended fields."""
    live = WorkflowLiveState(
        run_id="r1",
        workflow_name="wf",
        active_routes={"router": ["branch_a"]},
        pending_interrupts=[{"interrupt_id": "i1", "node_name": "ask"}],
        node_errors={"step_x": "boom"},
    )
    assert live.active_routes == {"router": ["branch_a"]}
    assert live.pending_interrupts == [{"interrupt_id": "i1", "node_name": "ask"}]
    assert live.node_errors == {"step_x": "boom"}

    default_live = WorkflowLiveState()
    assert default_live.active_routes == {}
    assert default_live.pending_interrupts == []
    assert default_live.node_errors == {}

    checkpoint = WorkflowCheckpoint(
        run_id="r1",
        workflow_name="wf",
        status="paused",
        pending_interrupts=(
            PendingInterrupt(
                interrupt_id="i1",
                node_name="ask",
                message="Confirm?",
                payload={"amount": 10},
                response_schema={"type": "boolean"},
            ),
        ),
        resume_inputs={"i0": True},
        node_errors={"n1": "timeout"},
        node_visits={"ask": 1},
        active_routes={"router": ["ask"]},
        replay_log={
            "k1": DynamicRunRecord(
                run_id="k1",
                parent_node="parent",
                target_node="child",
                status="completed",
                output={"ok": True},
                use_as_output=True,
            )
        },
    )
    restored = WorkflowCheckpoint.from_bytes(checkpoint.to_bytes())
    assert restored == checkpoint
