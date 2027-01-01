"""Multi-turn AgentRuntime, ModelProvider protocols, and turn streaming frames."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.runtime._relay import (
        GENERATION_OPTIONS_CONTEXT_KEY,
        AgentStreamFrame,
        BatchedModelProvider,
        GenerationOptions,
        ModelDelta,
        ModelProvider,
        RetryPolicy,
        ToolApprovalHandler,
        TurnRequest,
        TurnResponse,
    )
    from vertebra.agent.runtime.core import AgentRuntime

__all__ = (
    "GENERATION_OPTIONS_CONTEXT_KEY",
    "AgentRuntime",
    "AgentStreamFrame",
    "BatchedModelProvider",
    "GenerationOptions",
    "ModelDelta",
    "ModelProvider",
    "RetryPolicy",
    "ToolApprovalHandler",
    "TurnRequest",
    "TurnResponse",
)

__lazy_modules__ = (
    "vertebra.agent.runtime._relay",
    "vertebra.agent.runtime.core",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "GENERATION_OPTIONS_CONTEXT_KEY": ("vertebra.agent.runtime._relay", "GENERATION_OPTIONS_CONTEXT_KEY"),
    "AgentRuntime": ("vertebra.agent.runtime.core", "AgentRuntime"),
    "AgentStreamFrame": ("vertebra.agent.runtime._relay", "AgentStreamFrame"),
    "BatchedModelProvider": ("vertebra.agent.runtime._relay", "BatchedModelProvider"),
    "GenerationOptions": ("vertebra.agent.runtime._relay", "GenerationOptions"),
    "ModelDelta": ("vertebra.agent.runtime._relay", "ModelDelta"),
    "ModelProvider": ("vertebra.agent.runtime._relay", "ModelProvider"),
    "RetryPolicy": ("vertebra.agent.runtime._relay", "RetryPolicy"),
    "ToolApprovalHandler": ("vertebra.agent.runtime._relay", "ToolApprovalHandler"),
    "TurnRequest": ("vertebra.agent.runtime._relay", "TurnRequest"),
    "TurnResponse": ("vertebra.agent.runtime._relay", "TurnResponse"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
