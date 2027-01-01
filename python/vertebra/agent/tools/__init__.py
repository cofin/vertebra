"""Typed tool adaptation and caller-bound confirmation for neutral providers."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.tools.adapter import build_tools

__all__ = ("build_tools",)

__lazy_modules__ = ("vertebra.agent.tools.adapter",)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "build_tools": ("vertebra.agent.tools.adapter", "build_tools"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
