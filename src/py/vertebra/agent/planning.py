"""Hierarchical PlanTree goal decomposition and checkpoint serialization.

Provides ``PlanTree``, ``PlanNode``, and ``PlanNodeStatus`` for decomposing
complex objectives into parent-child dependency trees, persisting checkpoints,
and compiling leaf steps into an executable ``Workflow`` DAG.
"""

import copy
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

import msgspec

from vertebra.agent.agents import Agent
from vertebra.agent.core.context import AgentContext
from vertebra.agent.runtime import AgentRuntime, GenerationOptions, TurnRequest
from vertebra.agent.workflow import (
    Edge,
    FunctionNode,
    Workflow,
    WorkflowAction,
    WorkflowContext,
    WorkflowPlan,
    WorkflowPlanCheckpoint,
    WorkflowPlanStep,
)
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

__all__ = (
    "WORKFLOW_PLAN_OUTPUT_SCHEMA",
    "PlanNode",
    "PlanNodeStatus",
    "PlanTree",
    "WorkflowPlanDraft",
    "WorkflowPlanner",
)

PlanNodeStatus = Literal[
    "pending",
    "ready",
    "running",
    "completed",
    "failed",
    "skipped",
]


class PlanNode(msgspec.Struct, frozen=True, kw_only=True):
    """Hierarchical goal, subtask, or action item in a PlanTree."""

    id: str
    """Unique node identifier within the `PlanTree`."""
    title: str
    """Concise summary title of the goal or subtask."""
    description: str = ""
    """Detailed specification or acceptance criteria for the node."""
    parent_id: str | None = None
    """Identifier of the parent `PlanNode`, or `None` for top-level goals."""
    depends_on: tuple[str, ...] = ()
    """Prerequisite node IDs that must complete before this node becomes ready."""
    assigned_agent: str | None = None
    """Optional specialist `Agent.name` assigned to execute this node."""
    status: PlanNodeStatus = "pending"
    """Execution lifecycle state (`pending`, `ready`, `running`, `completed`, `failed`, `skipped`)."""
    output: Any = None
    """Result payload or error details recorded upon node completion."""
    children: tuple[str, ...] = ()
    """Ordered child subtask node IDs decomposed under this node."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Custom planning metadata attached to the node."""


class PlanTree:
    """Hierarchical task planner managing parent-child goals and checkpoint snapshots."""

    def __init__(self, root_id: str = "root", *, root_goal: str | None = None) -> None:
        self.root_id = root_id
        self._nodes: dict[str, PlanNode] = {}
        if root_goal is not None:
            self._nodes[root_id] = PlanNode(id=root_id, title=root_goal)

    def add_node(self, node: PlanNode) -> PlanNode:
        """Register a PlanNode in the PlanTree, linking to its parent if present."""
        self._nodes[node.id] = node
        if node.parent_id and node.parent_id in self._nodes:
            parent = self._nodes[node.parent_id]
            if node.id not in parent.children:
                self._nodes[parent.id] = msgspec.structs.replace(
                    parent,
                    status="running" if parent.status == "pending" else parent.status,
                    children=parent.children + (node.id,),
                )
        return node

    def add_step(
        self,
        id: str,
        title: str | None = None,
        *,
        description: str = "",
        parent_id: str | None = None,
        depends_on: Sequence[str] = (),
        assigned_agent: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> PlanNode:
        """Create and register a PlanNode, attaching to the root node when present."""
        resolved_parent = parent_id
        if resolved_parent is None and id != self.root_id and self.root_id in self._nodes:
            resolved_parent = self.root_id
        node = PlanNode(
            id=id,
            title=title or id,
            description=description,
            parent_id=resolved_parent,
            depends_on=tuple(depends_on),
            assigned_agent=assigned_agent,
            metadata=dict(metadata or {}),
        )
        return self.add_node(node)

    def get_node(self, node_id: str) -> PlanNode | None:
        """Retrieve a node by its identifier."""
        return self._nodes.get(node_id)

    def list_nodes(self) -> list[PlanNode]:
        """Return all nodes in the tree."""
        return list(self._nodes.values())

    def expand_subtasks(self, parent_id: str, subtasks: Sequence[PlanNode]) -> None:
        """Dynamically decompose a parent goal into sequenced or parallel subtasks."""
        parent = self._nodes.get(parent_id)
        if parent is None:
            raise ValueError(f"Parent node '{parent_id}' does not exist in PlanTree")

        new_children = list(parent.children)
        for sub in subtasks:
            self._nodes[sub.id] = msgspec.structs.replace(sub, parent_id=parent_id)
            if sub.id not in new_children:
                new_children.append(sub.id)

        self._nodes[parent_id] = msgspec.structs.replace(
            parent,
            status="running" if parent.status == "pending" else parent.status,
            children=tuple(new_children),
        )

    def ready_nodes(self) -> list[PlanNode]:
        """Return all pending or ready leaf nodes whose dependencies are all completed."""
        ready: list[PlanNode] = []
        for node in self._nodes.values():
            if node.children or node.status not in ("pending", "ready"):
                continue
            deps_met = True
            for dep_id in node.depends_on:
                dep_node = self._nodes.get(dep_id)
                if dep_node is None or dep_node.status != "completed":
                    deps_met = False
                    break
            if deps_met:
                ready.append(node)
        return ready

    def mark_running(self, node_id: str) -> None:
        """Mark a node as running."""
        self._update_status(node_id, "running")

    def mark_completed(self, node_id: str, output: Any = None) -> None:
        """Mark a node as completed and update parent if all children are done."""
        self._update_status(node_id, "completed", output=output)

    def mark_failed(self, node_id: str, error: Any = None) -> None:
        """Mark a node as failed."""
        self._update_status(node_id, "failed", output={"error": str(error)})

    def mark_skipped(self, node_id: str) -> None:
        """Mark a node as skipped."""
        self._update_status(node_id, "skipped")

    def to_checkpoint_bytes(self) -> bytes:
        """Serialize the entire PlanTree state to canonical JSON bytes."""
        return encode_json_bytes(_PlanTreeCheckpoint(root_id=self.root_id, nodes=tuple(self._nodes.values())))

    @classmethod
    def from_checkpoint_bytes(cls, data: bytes) -> "PlanTree":
        """Reconstruct a PlanTree from serialized checkpoint bytes."""
        checkpoint: _PlanTreeCheckpoint = decode_json(data, type=_PlanTreeCheckpoint)
        tree = cls(root_id=checkpoint.root_id)
        for node in checkpoint.nodes:
            tree._nodes[node.id] = node
        return tree

    def to_workflow(
        self,
        agents: Mapping[str, Agent] | None = None,
        *,
        executors: Mapping[str, Callable[[WorkflowContext], Any]] | None = None,
    ) -> Workflow:
        """Compile leaf nodes into a graph ``Workflow``, using explicit application executors when supplied."""
        agent_map = dict(agents or {})
        leaf_nodes = [node for node in self._nodes.values() if not node.children]
        leaf_ids = {node.id for node in leaf_nodes}
        nodes: list[FunctionNode] = []
        edges: list[Edge] = []

        for node in leaf_nodes:
            node_id = node.id
            for dep_id in node.depends_on:
                if dep_id not in leaf_ids:
                    msg = f"PlanNode '{node_id}' references unknown or non-leaf dependency '{dep_id}'"
                    raise ValueError(msg)
                edges.append(Edge(source=dep_id, target=node_id))

            assigned_agent = agent_map.get(node.assigned_agent) if node.assigned_agent else None

            async def _executor(ctx: WorkflowContext, *, tid: str = node_id, ag: Agent | None = assigned_agent) -> Any:
                if ag is not None:
                    return f"Executed {tid} with {ag.name}"
                return f"Executed {tid}"

            fn = _executor if executors is None else executors.get(node_id)
            if fn is None:
                raise ValueError(f"No workflow executor registered for node '{node_id}'")
            nodes.append(
                FunctionNode(
                    fn=fn,
                    name=node_id,
                    description=node.description or node.title,
                )
            )

        return Workflow(name=f"workflow_{self.root_id}", edges=tuple(edges), nodes=tuple(nodes))

    def _update_status(self, node_id: str, status: PlanNodeStatus, output: Any = None) -> None:
        node = self._nodes.get(node_id)
        if node is None:
            raise ValueError(f"Node '{node_id}' not found")
        self._nodes[node_id] = msgspec.structs.replace(
            node,
            status=status,
            output=output if output is not None else node.output,
        )

        if status == "completed" and node.parent_id:
            parent = self._nodes.get(node.parent_id)
            if (
                parent is not None
                and parent.children
                and all(
                    self._nodes.get(cid) is not None and self._nodes[cid].status == "completed"
                    for cid in parent.children
                )
            ):
                self._update_status(parent.id, "completed")


class WorkflowPlanDraft(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Typed structured output schema for model-authored workflow plans."""

    steps: tuple[WorkflowPlanStep, ...]


WORKFLOW_PLAN_OUTPUT_SCHEMA: dict[str, Any] = msgspec.json.schema(WorkflowPlanDraft)


class WorkflowPlanner:
    """Produce typed workflow plans with a dedicated tool-free AgentRuntime."""

    def __init__(self, runtime: AgentRuntime, actions: Mapping[str, WorkflowAction]) -> None:
        self.runtime = runtime
        self.actions = dict(actions)

    @staticmethod
    def output_schema() -> dict[str, Any]:
        """Return a deep copy of the JSON schema describing ``WorkflowPlanDraft``."""
        return copy.deepcopy(WORKFLOW_PLAN_OUTPUT_SCHEMA)

    async def create_plan(self, objective: str, *, name: str, context: AgentContext) -> WorkflowPlan:
        """Request and validate an authored plan using the caller's visible catalog."""
        return await self._generate(objective, name, context)

    async def revise_plan(
        self, objective: str, checkpoint: WorkflowPlanCheckpoint, *, context: AgentContext
    ) -> WorkflowPlan:
        """Request a revised plan without sharing results or confirmation tickets with the model."""
        return await self._generate(objective, checkpoint.plan.name, context, checkpoint)

    async def _generate(
        self,
        objective: str,
        name: str,
        context: AgentContext,
        checkpoint: WorkflowPlanCheckpoint | None = None,
    ) -> WorkflowPlan:
        if not isinstance(self.runtime.agent, Agent) or self.runtime.agent.tools:
            raise ValueError("Workflow planning requires a dedicated agent without executable tools")
        visible = {key: action for key, action in self.actions.items() if action.is_visible(context)}
        catalog = [
            {
                "action": key,
                "kind": action.kind,
                "description": action.tool.description,
                "input_schema": action.tool.input_schema,
            }
            for key, action in visible.items()
        ]
        data: dict[str, Any] = {
            "objective": objective,
            "available_actions": catalog,
            "output_schema": WORKFLOW_PLAN_OUTPUT_SCHEMA,
        }
        if checkpoint is not None:
            hidden = {step.id for step in checkpoint.plan.steps if step.action not in visible}
            if hidden:
                raise ValueError("A workflow revision cannot expose a previously registered action")
            data["current_steps"] = checkpoint.plan.steps
            data["protected_steps"] = sorted(
                set(checkpoint.completed_nodes) | set(checkpoint.failed_nodes) | checkpoint.reservations.keys()
            )
        request = TurnRequest(
            prompt=(
                'Return a single JSON object matching "output_schema" with a "steps" array. Each step has "id", '
                '"action", optional "depends_on" with step IDs, optional "arguments" with literal JSON values, and '
                'optional "bindings" mapping argument names to {"step_id": "dependency", "path": ["field", 0]}. '
                "Use only available actions, bind outputs only from direct dependencies, and retain protected "
                "steps unchanged. Do not execute actions.\n" + encode_json(data)
            ),
            generation_options=GenerationOptions(output_schema=WORKFLOW_PLAN_OUTPUT_SCHEMA),
        )
        response = await self.runtime.run_turn(request, context=context)
        if response.status != "completed":
            raise RuntimeError(f"Workflow planning did not complete ({response.status})")
        raw_json = _strip_exact_json_fence(response.text)
        try:
            draft: WorkflowPlanDraft = decode_json(raw_json, type=WorkflowPlanDraft)
        except (msgspec.DecodeError, msgspec.ValidationError) as exc:
            msg = f"Workflow planner returned invalid plan JSON: {exc}"
            raise ValueError(msg) from exc
        plan = WorkflowPlan(name=name, steps=draft.steps)
        plan.validate(visible, context)
        return plan


class _PlanTreeCheckpoint(msgspec.Struct, frozen=True, kw_only=True, rename={"root_id": "rootId"}):
    """Wire document for a serialized PlanTree."""

    root_id: str = "root"
    nodes: tuple[PlanNode, ...] = ()


def _strip_exact_json_fence(text: str) -> str:
    stripped = text.strip()
    if not stripped.startswith("```") or not stripped.endswith("```"):
        return stripped
    first_newline = stripped.find("\n")
    if first_newline == -1:
        return stripped
    header = stripped[3:first_newline].strip().lower()
    if header not in ("", "json"):
        return stripped
    return stripped[first_newline + 1 : -3].strip()
