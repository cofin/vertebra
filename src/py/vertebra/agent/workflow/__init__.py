"""Workflow subpackage exposing graph primitives, node wrappers, and durable plan execution."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.workflow.engine import WorkflowEngine
    from vertebra.agent.workflow.graph import (
        DEFAULT_ROUTE,
        DynamicRunRecord,
        Edge,
        Node,
        PendingInterrupt,
        PlanRunStatus,
        RequestInput,
        RetryConfig,
        RouteKey,
        RouteResult,
        RunStatus,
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
    from vertebra.agent.workflow.plan import (
        WorkflowAction,
        WorkflowOutputBinding,
        WorkflowPlan,
        WorkflowPlanCheckpoint,
        WorkflowPlanStep,
        WorkflowReservation,
    )

__all__ = (
    "DEFAULT_ROUTE",
    "ClassifierNode",
    "DynamicRunRecord",
    "Edge",
    "FunctionNode",
    "JoinNode",
    "Node",
    "PendingInterrupt",
    "PlanRunStatus",
    "RequestInput",
    "RetryConfig",
    "RouteKey",
    "RouteResult",
    "RunStatus",
    "ToolNode",
    "Workflow",
    "WorkflowAction",
    "WorkflowCheckpoint",
    "WorkflowContext",
    "WorkflowEngine",
    "WorkflowLiveState",
    "WorkflowOutputBinding",
    "WorkflowPlan",
    "WorkflowPlanCheckpoint",
    "WorkflowPlanStep",
    "WorkflowReservation",
    "node",
    "route_token",
)

__lazy_modules__ = [
    "vertebra.agent.workflow.engine",
    "vertebra.agent.workflow.graph",
    "vertebra.agent.workflow.nodes",
    "vertebra.agent.workflow.plan",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DEFAULT_ROUTE": ("vertebra.agent.workflow.graph", "DEFAULT_ROUTE"),
    "ClassifierNode": ("vertebra.agent.workflow.nodes", "ClassifierNode"),
    "DynamicRunRecord": ("vertebra.agent.workflow.graph", "DynamicRunRecord"),
    "Edge": ("vertebra.agent.workflow.graph", "Edge"),
    "FunctionNode": ("vertebra.agent.workflow.nodes", "FunctionNode"),
    "JoinNode": ("vertebra.agent.workflow.nodes", "JoinNode"),
    "Node": ("vertebra.agent.workflow.graph", "Node"),
    "PendingInterrupt": ("vertebra.agent.workflow.graph", "PendingInterrupt"),
    "PlanRunStatus": ("vertebra.agent.workflow.graph", "PlanRunStatus"),
    "RequestInput": ("vertebra.agent.workflow.graph", "RequestInput"),
    "RetryConfig": ("vertebra.agent.workflow.graph", "RetryConfig"),
    "RouteKey": ("vertebra.agent.workflow.graph", "RouteKey"),
    "RouteResult": ("vertebra.agent.workflow.graph", "RouteResult"),
    "RunStatus": ("vertebra.agent.workflow.graph", "RunStatus"),
    "ToolNode": ("vertebra.agent.workflow.nodes", "ToolNode"),
    "Workflow": ("vertebra.agent.workflow.graph", "Workflow"),
    "WorkflowAction": ("vertebra.agent.workflow.plan", "WorkflowAction"),
    "WorkflowCheckpoint": ("vertebra.agent.workflow.graph", "WorkflowCheckpoint"),
    "WorkflowContext": ("vertebra.agent.workflow.graph", "WorkflowContext"),
    "WorkflowEngine": ("vertebra.agent.workflow.engine", "WorkflowEngine"),
    "WorkflowLiveState": ("vertebra.agent.workflow.graph", "WorkflowLiveState"),
    "WorkflowOutputBinding": ("vertebra.agent.workflow.plan", "WorkflowOutputBinding"),
    "WorkflowPlan": ("vertebra.agent.workflow.plan", "WorkflowPlan"),
    "WorkflowPlanCheckpoint": ("vertebra.agent.workflow.plan", "WorkflowPlanCheckpoint"),
    "WorkflowPlanStep": ("vertebra.agent.workflow.plan", "WorkflowPlanStep"),
    "WorkflowReservation": ("vertebra.agent.workflow.plan", "WorkflowReservation"),
    "node": ("vertebra.agent.workflow.nodes", "node"),
    "route_token": ("vertebra.agent.workflow.graph", "route_token"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
