"""Vertebra Extendable Agentic Harness.

Provides native MCP 2026-07-28, A2A 1.0, multi-turn AgentRuntime,
PlanTree task decomposition, Workflow DAG orchestration, pluggable session stores,
streaming chat controllers, and GenAI telemetry.
"""

from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.agent import a2a, bridges, mcp, tools
    from vertebra.agent.a2a import (
        A2AConfig,
        A2AHttpHandler,
        A2AService,
        A2ATaskStore,
        AgentCard,
        AgentCardSigner,
        PushNotificationDispatcher,
    )
    from vertebra.agent.agents import (
        TRANSFER_TOOL_NAME,
        Agent,
        AgentGroup,
        AgentMessage,
    )
    from vertebra.agent.bridges import (
        A2AAgentBridge,
        MCPToolBridge,
        a2a_card_to_mcp_tools,
        mcp_service_to_a2a,
    )
    from vertebra.agent.controller import (
        AgentChatController,
        ChatRequest,
        ConfirmationDecisionRequest,
        QueuedTurnTicket,
        SessionHistory,
        SessionNotFoundError,
        TurnResult,
        agent_turn_channel,
    )
    from vertebra.agent.core import (
        AgentContext,
        BudgetExceededError,
        CallerIdentity,
        CancellationToken,
        CursorPage,
        GuardCallable,
        GuardChain,
        GuardProtocol,
        HubStreamBroker,
        JSONRPCError,
        JSONRPCException,
        JSONRPCRequest,
        JSONRPCResponse,
        JSONRPCRouter,
        PermissionDeniedError,
        ProgressCallback,
        ProgressReporter,
        RateLimitExceededError,
        RequireAuthenticated,
        RequireRoles,
        RequireScopes,
        SchemaBuilder,
        SchemaDigestCache,
        SseFrame,
        SseReplayBuffer,
        SseStreamBroker,
        TenantIsolationGuard,
        TokenBucketGuard,
        Tool,
        ToolAnnotations,
        ToolArgumentError,
        ToolCall,
        ToolExposure,
        ToolResult,
        ToolSpec,
        TurnBudget,
        authorize,
        bind_agent_context,
        current_agent_context,
        decode_cursor,
        encode_cursor,
        execute_tool_calls,
        paginate_sequence,
        resolve_stream_broker,
        scoped_topic,
        tool,
    )
    from vertebra.agent.mcp import (
        MCPCore,
        MCPHttpRequest,
        MCPHttpResponse,
        ToolRegistry,
    )
    from vertebra.agent.planning import (
        PlanNode,
        PlanNodeStatus,
        PlanTree,
        WorkflowPlanner,
    )
    from vertebra.agent.plugin import (
        AgentPlugin,
        AgentPluginConfig,
    )
    from vertebra.agent.providers import (
        AnthropicProvider,
        AzureOpenAIProvider,
        BedrockProvider,
        OllamaProvider,
        OpenAICompatibleProvider,
        OpenAIProvider,
        OpenRouterProvider,
    )
    from vertebra.agent.runtime import (
        AgentRuntime,
        AgentStreamFrame,
        BatchedModelProvider,
        ConfirmationCapacityError,
        ConfirmationGate,
        ConfirmationTicket,
        GoogleGenAIProvider,
        ModelDelta,
        ModelProvider,
        RetryPolicy,
        TurnRequest,
        TurnResponse,
    )
    from vertebra.agent.sessions import (
        ANONYMOUS_OWNER,
        AgentSessionStore,
        AlchemySessionStore,
        CacheSessionStore,
        MemorySessionStore,
        ObjectStoreSessionStore,
        SQLSpecSessionStore,
    )
    from vertebra.agent.telemetry import (
        AgentAuditEvent,
        AgentTelemetryRecorder,
    )
    from vertebra.agent.tools import build_tools
    from vertebra.agent.workflow import (
        Workflow,
        WorkflowAction,
        WorkflowCheckpoint,
        WorkflowContext,
        WorkflowEngine,
        WorkflowLiveState,
        WorkflowOutputBinding,
        WorkflowPlan,
        WorkflowPlanCheckpoint,
        WorkflowPlanStep,
        WorkflowReservation,
        WorkflowStep,
        WorkflowStepResult,
    )
    from vertebra.agent.workflow_store import (
        MemoryWorkflowCheckpointStore,
        SQLiteWorkflowCheckpointStore,
        StoredCheckpoint,
        WorkflowCheckpointStore,
    )

__all__ = (
    "A2AAgentBridge",
    "A2AConfig",
    "A2AHttpHandler",
    "A2AService",
    "A2ATaskStore",
    "ANONYMOUS_OWNER",
    "Agent",
    "AgentAuditEvent",
    "AgentCard",
    "AgentCardSigner",
    "AgentChatController",
    "AgentContext",
    "AgentGroup",
    "AgentMessage",
    "AgentPlugin",
    "AgentPluginConfig",
    "AgentRuntime",
    "AgentSessionStore",
    "AgentStreamFrame",
    "AgentTelemetryRecorder",
    "AlchemySessionStore",
    "AnthropicProvider",
    "AzureOpenAIProvider",
    "BatchedModelProvider",
    "BedrockProvider",
    "BudgetExceededError",
    "CacheSessionStore",
    "CallerIdentity",
    "CancellationToken",
    "ChatRequest",
    "ConfirmationCapacityError",
    "ConfirmationDecisionRequest",
    "ConfirmationGate",
    "ConfirmationTicket",
    "CursorPage",
    "GoogleGenAIProvider",
    "GuardCallable",
    "GuardChain",
    "GuardProtocol",
    "HubStreamBroker",
    "JSONRPCError",
    "JSONRPCException",
    "JSONRPCRequest",
    "JSONRPCResponse",
    "JSONRPCRouter",
    "MCPCore",
    "MCPHttpRequest",
    "MCPHttpResponse",
    "MCPToolBridge",
    "MemorySessionStore",
    "MemoryWorkflowCheckpointStore",
    "ModelDelta",
    "ModelProvider",
    "ObjectStoreSessionStore",
    "OllamaProvider",
    "OpenAICompatibleProvider",
    "OpenAIProvider",
    "OpenRouterProvider",
    "PermissionDeniedError",
    "PlanNode",
    "PlanNodeStatus",
    "PlanTree",
    "ProgressCallback",
    "ProgressReporter",
    "PushNotificationDispatcher",
    "QueuedTurnTicket",
    "RateLimitExceededError",
    "RequireAuthenticated",
    "RequireRoles",
    "RequireScopes",
    "RetryPolicy",
    "SQLiteWorkflowCheckpointStore",
    "SQLSpecSessionStore",
    "SchemaBuilder",
    "SchemaDigestCache",
    "SessionHistory",
    "SessionNotFoundError",
    "SseFrame",
    "SseReplayBuffer",
    "SseStreamBroker",
    "StoredCheckpoint",
    "TRANSFER_TOOL_NAME",
    "TenantIsolationGuard",
    "TokenBucketGuard",
    "Tool",
    "ToolAnnotations",
    "ToolArgumentError",
    "ToolCall",
    "ToolExposure",
    "ToolRegistry",
    "ToolResult",
    "ToolSpec",
    "TurnBudget",
    "TurnRequest",
    "TurnResponse",
    "TurnResult",
    "Workflow",
    "WorkflowAction",
    "WorkflowCheckpoint",
    "WorkflowCheckpointStore",
    "WorkflowContext",
    "WorkflowEngine",
    "WorkflowLiveState",
    "WorkflowOutputBinding",
    "WorkflowPlan",
    "WorkflowPlanCheckpoint",
    "WorkflowPlanStep",
    "WorkflowPlanner",
    "WorkflowReservation",
    "WorkflowStep",
    "WorkflowStepResult",
    "a2a",
    "a2a_card_to_mcp_tools",
    "agent_turn_channel",
    "authorize",
    "bind_agent_context",
    "bridges",
    "build_tools",
    "current_agent_context",
    "decode_cursor",
    "encode_cursor",
    "execute_tool_calls",
    "mcp",
    "mcp_service_to_a2a",
    "paginate_sequence",
    "resolve_stream_broker",
    "scoped_topic",
    "tool",
    "tools",
)

_TOOLS_EXPORTS = frozenset({"build_tools"})

_CORE_EXPORTS = frozenset(
    {
        "AgentContext",
        "BudgetExceededError",
        "CallerIdentity",
        "CancellationToken",
        "CursorPage",
        "GuardCallable",
        "GuardChain",
        "GuardProtocol",
        "HubStreamBroker",
        "JSONRPCError",
        "JSONRPCException",
        "JSONRPCRequest",
        "JSONRPCResponse",
        "JSONRPCRouter",
        "PermissionDeniedError",
        "ProgressCallback",
        "ProgressReporter",
        "RateLimitExceededError",
        "RequireAuthenticated",
        "RequireRoles",
        "RequireScopes",
        "SchemaBuilder",
        "SchemaDigestCache",
        "SseFrame",
        "SseReplayBuffer",
        "SseStreamBroker",
        "TenantIsolationGuard",
        "TokenBucketGuard",
        "Tool",
        "ToolAnnotations",
        "ToolArgumentError",
        "ToolCall",
        "ToolExposure",
        "ToolResult",
        "ToolSpec",
        "TurnBudget",
        "authorize",
        "bind_agent_context",
        "current_agent_context",
        "decode_cursor",
        "encode_cursor",
        "execute_tool_calls",
        "paginate_sequence",
        "resolve_stream_broker",
        "scoped_topic",
        "tool",
    }
)

_TELEMETRY_EXPORTS = frozenset(
    {
        "AgentAuditEvent",
        "AgentTelemetryRecorder",
    }
)

_A2A_EXPORTS = frozenset(
    {
        "A2AConfig",
        "A2AHttpHandler",
        "A2AService",
        "A2ATaskStore",
        "AgentCard",
        "AgentCardSigner",
        "PushNotificationDispatcher",
    }
)

_BRIDGE_EXPORTS = frozenset(
    {
        "A2AAgentBridge",
        "MCPToolBridge",
        "a2a_card_to_mcp_tools",
        "mcp_service_to_a2a",
    }
)

_AGENT_EXPORTS = frozenset(
    {
        "Agent",
        "AgentGroup",
        "AgentMessage",
        "TRANSFER_TOOL_NAME",
    }
)

_PLANNING_EXPORTS = frozenset(
    {
        "PlanNode",
        "PlanNodeStatus",
        "PlanTree",
        "WorkflowPlanner",
    }
)

_RUNTIME_EXPORTS = frozenset(
    {
        "AgentRuntime",
        "AgentStreamFrame",
        "BatchedModelProvider",
        "ConfirmationCapacityError",
        "ConfirmationGate",
        "ConfirmationTicket",
        "GoogleGenAIProvider",
        "ModelDelta",
        "ModelProvider",
        "RetryPolicy",
        "TurnRequest",
        "TurnResponse",
    }
)

_WORKFLOW_EXPORTS = frozenset(
    {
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
        "WorkflowStep",
        "WorkflowStepResult",
    }
)

_WORKFLOW_STORE_EXPORTS = frozenset(
    {"MemoryWorkflowCheckpointStore", "SQLiteWorkflowCheckpointStore", "StoredCheckpoint", "WorkflowCheckpointStore"}
)

_SESSION_EXPORTS = frozenset(
    {
        "ANONYMOUS_OWNER",
        "AgentSessionStore",
        "AlchemySessionStore",
        "CacheSessionStore",
        "MemorySessionStore",
        "ObjectStoreSessionStore",
        "SQLSpecSessionStore",
    }
)

_CONTROLLER_EXPORTS = frozenset(
    {
        "AgentChatController",
        "ChatRequest",
        "ConfirmationDecisionRequest",
        "QueuedTurnTicket",
        "SessionHistory",
        "SessionNotFoundError",
        "TurnResult",
        "agent_turn_channel",
    }
)

_PLUGIN_EXPORTS = frozenset(
    {
        "AgentPlugin",
        "AgentPluginConfig",
    }
)


_PROVIDER_EXPORTS = frozenset(
    {
        "AnthropicProvider",
        "AzureOpenAIProvider",
        "BedrockProvider",
        "OllamaProvider",
        "OpenAICompatibleProvider",
        "OpenAIProvider",
        "OpenRouterProvider",
    }
)


def __getattr__(name: str) -> Any:
    """Lazy-load agent package exports on first attribute access."""
    if name == "tools":
        mod = ensure_module("vertebra.agent.tools")
        globals()["tools"] = mod
        return mod

    if name in _TOOLS_EXPORTS:
        mod = ensure_module("vertebra.agent.tools")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name == "a2a":
        mod = ensure_module("vertebra.agent.a2a")
        globals()["a2a"] = mod
        return mod

    if name == "bridges":
        mod = ensure_module("vertebra.agent.bridges")
        globals()["bridges"] = mod
        return mod

    if name == "mcp":
        mod = ensure_module("vertebra.agent.mcp")
        globals()["mcp"] = mod
        return mod

    if name in ("ToolRegistry", "MCPCore", "MCPHttpRequest", "MCPHttpResponse"):
        mod = ensure_module("vertebra.agent.mcp")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _CORE_EXPORTS:
        mod = ensure_module("vertebra.agent.core")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _TELEMETRY_EXPORTS:
        mod = ensure_module("vertebra.agent.telemetry")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _A2A_EXPORTS:
        mod = ensure_module("vertebra.agent.a2a")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _BRIDGE_EXPORTS:
        mod = ensure_module("vertebra.agent.bridges")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _AGENT_EXPORTS:
        mod = ensure_module("vertebra.agent.agents")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _PLANNING_EXPORTS:
        mod = ensure_module("vertebra.agent.planning")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _RUNTIME_EXPORTS:
        mod = ensure_module("vertebra.agent.runtime")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _WORKFLOW_EXPORTS:
        mod = ensure_module("vertebra.agent.workflow")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _WORKFLOW_STORE_EXPORTS:
        mod = ensure_module("vertebra.agent.workflow_store")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _SESSION_EXPORTS:
        mod = ensure_module("vertebra.agent.sessions")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _CONTROLLER_EXPORTS:
        mod = ensure_module("vertebra.agent.controller")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _PLUGIN_EXPORTS:
        mod = ensure_module("vertebra.agent.plugin")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    if name in _PROVIDER_EXPORTS:
        mod = ensure_module("vertebra.agent.providers")
        val = getattr(mod, name)
        globals()[name] = val
        return val

    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
