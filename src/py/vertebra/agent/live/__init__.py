"""Real-time multimodal live bridges for Vertebra agent endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.agent._lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.live.gemini import (
        GeminiLiveBridge,
        GeminiLiveConfig,
        GeminiLiveUpstream,
        GeminiLiveUpstreamFactory,
        LiveToolApprovalHandler,
    )

__all__ = (
    "GeminiLiveBridge",
    "GeminiLiveConfig",
    "GeminiLiveUpstream",
    "GeminiLiveUpstreamFactory",
    "LiveToolApprovalHandler",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "GeminiLiveBridge": ("vertebra.agent.live.gemini", "GeminiLiveBridge"),
    "GeminiLiveConfig": ("vertebra.agent.live.gemini", "GeminiLiveConfig"),
    "GeminiLiveUpstream": ("vertebra.agent.live.gemini", "GeminiLiveUpstream"),
    "GeminiLiveUpstreamFactory": ("vertebra.agent.live.gemini", "GeminiLiveUpstreamFactory"),
    "LiveToolApprovalHandler": ("vertebra.agent.live.gemini", "LiveToolApprovalHandler"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORTS)
