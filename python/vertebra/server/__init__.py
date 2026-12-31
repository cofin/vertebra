"""Vertebra HTTP Server — multi-protocol support and platform diagnostics."""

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
    from vertebra.server.realtime.webtransport import (
        WebTransportDispatcher,
        WebTransportHandler,
        WebTransportRecvStream,
        WebTransportSendStream,
        WebTransportSession,
        WebTransportStream,
        register_webtransport_handler,
    )
    from vertebra.server.worker import Worker, run_worker

__all__ = (
    "CgroupQuota",
    "HealthProbeServer",
    "LameDuckController",
    "PlatformAdapter",
    "SHMAllocationPolicy",
    "WebTransportDispatcher",
    "WebTransportHandler",
    "WebTransportRecvStream",
    "WebTransportSendStream",
    "WebTransportSession",
    "WebTransportStream",
    "Worker",
    "ZPagesConfig",
    "ZPagesPlugin",
    "ZPagesRegistry",
    "register_webtransport_handler",
    "run_worker",
)

__lazy_modules__ = [
    "vertebra.server.realtime.webtransport",
    "vertebra.server.platform",
    "vertebra.server.worker",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "CgroupQuota": ("vertebra.server.platform", "CgroupQuota"),
    "HealthProbeServer": ("vertebra.server.platform", "HealthProbeServer"),
    "LameDuckController": ("vertebra.server.platform", "LameDuckController"),
    "PlatformAdapter": ("vertebra.server.platform", "PlatformAdapter"),
    "SHMAllocationPolicy": ("vertebra.server.platform", "SHMAllocationPolicy"),
    "WebTransportDispatcher": ("vertebra.server.realtime.webtransport", "WebTransportDispatcher"),
    "WebTransportHandler": ("vertebra.server.realtime.webtransport", "WebTransportHandler"),
    "WebTransportRecvStream": ("vertebra.server.realtime.webtransport", "WebTransportRecvStream"),
    "WebTransportSendStream": ("vertebra.server.realtime.webtransport", "WebTransportSendStream"),
    "WebTransportSession": ("vertebra.server.realtime.webtransport", "WebTransportSession"),
    "WebTransportStream": ("vertebra.server.realtime.webtransport", "WebTransportStream"),
    "Worker": ("vertebra.server.worker", "Worker"),
    "ZPagesConfig": ("vertebra.server.platform", "ZPagesConfig"),
    "ZPagesPlugin": ("vertebra.server.platform", "ZPagesPlugin"),
    "ZPagesRegistry": ("vertebra.server.platform", "ZPagesRegistry"),
    "register_webtransport_handler": ("vertebra.server.realtime.webtransport", "register_webtransport_handler"),
    "run_worker": ("vertebra.server.worker", "run_worker"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
