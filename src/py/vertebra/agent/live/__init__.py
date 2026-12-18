"""Real-time multimodal live bridges for Vertebra agent endpoints."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.live.gemini import (
        GeminiLiveBridge,
        GeminiLiveConfig,
        GeminiLiveSession,
        GeminiLiveUpstream,
        GeminiLiveUpstreamFactory,
        LiveContextUpdate,
        LiveToolApprovalHandler,
    )

__all__ = (
    "GeminiLiveBridge",
    "GeminiLiveConfig",
    "GeminiLiveSession",
    "GeminiLiveUpstream",
    "GeminiLiveUpstreamFactory",
    "LiveContextUpdate",
    "LiveToolApprovalHandler",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "GeminiLiveBridge": ("vertebra.agent.live.gemini", "GeminiLiveBridge"),
    "GeminiLiveConfig": ("vertebra.agent.live.gemini", "GeminiLiveConfig"),
    "GeminiLiveSession": ("vertebra.agent.live.gemini", "GeminiLiveSession"),
    "GeminiLiveUpstream": ("vertebra.agent.live.gemini", "GeminiLiveUpstream"),
    "GeminiLiveUpstreamFactory": ("vertebra.agent.live.gemini", "GeminiLiveUpstreamFactory"),
    "LiveContextUpdate": ("vertebra.agent.live.gemini", "LiveContextUpdate"),
    "LiveToolApprovalHandler": ("vertebra.agent.live.gemini", "LiveToolApprovalHandler"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORTS)
