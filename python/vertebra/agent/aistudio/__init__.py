"""Google AI Studio Build project exporter for Vertebra applications."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.aistudio.exporter import (
        MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API,
        AIStudioExportConfig,
        AIStudioExportResult,
        AIStudioRuntime,
        export_aistudio_app,
        synthesize_schema_mock,
    )

__all__ = (
    "MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API",
    "AIStudioExportConfig",
    "AIStudioExportResult",
    "AIStudioRuntime",
    "export_aistudio_app",
    "synthesize_schema_mock",
)

__lazy_modules__ = ("vertebra.agent.aistudio.exporter",)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API": (
        "vertebra.agent.aistudio.exporter",
        "MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API",
    ),
    "AIStudioExportConfig": ("vertebra.agent.aistudio.exporter", "AIStudioExportConfig"),
    "AIStudioExportResult": ("vertebra.agent.aistudio.exporter", "AIStudioExportResult"),
    "AIStudioRuntime": ("vertebra.agent.aistudio.exporter", "AIStudioRuntime"),
    "export_aistudio_app": ("vertebra.agent.aistudio.exporter", "export_aistudio_app"),
    "synthesize_schema_mock": ("vertebra.agent.aistudio.exporter", "synthesize_schema_mock"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
