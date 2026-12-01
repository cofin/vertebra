"""Vertebra HTTP Server — multi-protocol support and platform diagnostics."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.server.platform import (
        CgroupQuota,
        HealthProbeServer,
        LameDuckController,
        PlatformAdapter,
        SHMAllocationPolicy,
        ZPagesConfig,
        ZPagesPlugin,
        ZPagesRegistry,
    )
    from vertebra.server.worker import Worker, run_worker

__all__ = (
    "CgroupQuota",
    "HealthProbeServer",
    "LameDuckController",
    "PlatformAdapter",
    "SHMAllocationPolicy",
    "Worker",
    "ZPagesConfig",
    "ZPagesPlugin",
    "ZPagesRegistry",
    "run_worker",
)

__lazy_modules__ = [
    "vertebra.server.platform",
    "vertebra.server.worker",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "CgroupQuota": ("vertebra.server.platform", "CgroupQuota"),
    "HealthProbeServer": ("vertebra.server.platform", "HealthProbeServer"),
    "LameDuckController": ("vertebra.server.platform", "LameDuckController"),
    "PlatformAdapter": ("vertebra.server.platform", "PlatformAdapter"),
    "SHMAllocationPolicy": ("vertebra.server.platform", "SHMAllocationPolicy"),
    "Worker": ("vertebra.server.worker", "Worker"),
    "ZPagesConfig": ("vertebra.server.platform", "ZPagesConfig"),
    "ZPagesPlugin": ("vertebra.server.platform", "ZPagesPlugin"),
    "ZPagesRegistry": ("vertebra.server.platform", "ZPagesRegistry"),
    "run_worker": ("vertebra.server.worker", "run_worker"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
