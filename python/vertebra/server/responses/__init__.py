"""Response encoding, native submission, and worker task scheduling."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.server.responses.background import (
        get_worker_executor,
        shutdown_worker_executor,
    )
    from vertebra.server.responses.coercion import (
        submit_response,
        submit_response_raw,
    )
    from vertebra.server.responses.media import ResponseContentType
    from vertebra.server.responses.streaming import (
        PendingStream,
        submit_stream_frame,
    )

__all__ = (
    "PendingStream",
    "ResponseContentType",
    "get_worker_executor",
    "shutdown_worker_executor",
    "submit_response",
    "submit_response_raw",
    "submit_stream_frame",
)

__lazy_modules__ = [
    "vertebra.server.responses.background",
    "vertebra.server.responses.coercion",
    "vertebra.server.responses.media",
    "vertebra.server.responses.streaming",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "PendingStream": ("vertebra.server.responses.streaming", "PendingStream"),
    "ResponseContentType": ("vertebra.server.responses.media", "ResponseContentType"),
    "get_worker_executor": ("vertebra.server.responses.background", "get_worker_executor"),
    "shutdown_worker_executor": ("vertebra.server.responses.background", "shutdown_worker_executor"),
    "submit_response": ("vertebra.server.responses.coercion", "submit_response"),
    "submit_response_raw": ("vertebra.server.responses.coercion", "submit_response_raw"),
    "submit_stream_frame": ("vertebra.server.responses.streaming", "submit_stream_frame"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
