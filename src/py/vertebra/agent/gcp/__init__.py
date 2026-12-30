"""Native Google Cloud enterprise auth, safety hooks, grounding, and BigQuery analytics."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.gcp.auth import GCPAgentIdentityAuthProvider, GCPHookError
    from vertebra.agent.gcp.bigquery import BigQueryAgentAnalytics, BigQueryAnalyticsRecord
    from vertebra.agent.gcp.hooks import (
        GroundingCitation,
        GroundingHook,
        GroundingResult,
        ModelArmorHook,
        ModelArmorVerdict,
    )

__all__ = (
    "BigQueryAgentAnalytics",
    "BigQueryAnalyticsRecord",
    "GCPAgentIdentityAuthProvider",
    "GCPHookError",
    "GroundingCitation",
    "GroundingHook",
    "GroundingResult",
    "ModelArmorHook",
    "ModelArmorVerdict",
)

__lazy_modules__ = [
    "vertebra.agent.gcp.auth",
    "vertebra.agent.gcp.bigquery",
    "vertebra.agent.gcp.hooks",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "BigQueryAgentAnalytics": ("vertebra.agent.gcp.bigquery", "BigQueryAgentAnalytics"),
    "BigQueryAnalyticsRecord": ("vertebra.agent.gcp.bigquery", "BigQueryAnalyticsRecord"),
    "GCPAgentIdentityAuthProvider": ("vertebra.agent.gcp.auth", "GCPAgentIdentityAuthProvider"),
    "GCPHookError": ("vertebra.agent.gcp.auth", "GCPHookError"),
    "GroundingCitation": ("vertebra.agent.gcp.hooks", "GroundingCitation"),
    "GroundingHook": ("vertebra.agent.gcp.hooks", "GroundingHook"),
    "GroundingResult": ("vertebra.agent.gcp.hooks", "GroundingResult"),
    "ModelArmorHook": ("vertebra.agent.gcp.hooks", "ModelArmorHook"),
    "ModelArmorVerdict": ("vertebra.agent.gcp.hooks", "ModelArmorVerdict"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
