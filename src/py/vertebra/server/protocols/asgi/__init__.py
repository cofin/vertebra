"""ASGI 3.0 server package for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra._vertebra import AsgiScope, AsgiStreamChannel
    from vertebra.server.protocols.asgi._sse import (
        DEFAULT_SSE_HEADERS,
        SseEvent,
        SseResponse,
        extract_last_event_id,
    )
    from vertebra.server.protocols.asgi._websocket import (
        WebSocketDisconnect,
        WebSocketHandshakeResult,
        WebSocketSession,
        run_asgi_websocket,
    )
    from vertebra.server.protocols.asgi._wire import (
        HeaderFilter,
        PathSendResponse,
        TrailerResponse,
        WebSocketHttpResponse,
        ZeroCopySendResponse,
        compile_guard_pattern,
        is_static_route,
    )
    from vertebra.server.protocols.asgi.queues import (
        AsgiProtocolError,
        AsgiReceive,
        AsgiResponse,
        AsgiSend,
        ChunkCallback,
    )
    from vertebra.server.protocols.asgi.runner import (
        FLAG_FINAL,
        FLAG_STREAMING,
        FLAG_TRAILERS,
        AsgiLifespan,
        AsgiRunner,
    )
    from vertebra.server.protocols.asgi.ws_bridge import (
        AsgiWebSocketRegistry,
        AsgiWebSocketRequest,
        AsgiWebSocketTarget,
    )

__all__ = (
    "DEFAULT_SSE_HEADERS",
    "FLAG_FINAL",
    "FLAG_STREAMING",
    "FLAG_TRAILERS",
    "AsgiLifespan",
    "AsgiProtocolError",
    "AsgiReceive",
    "AsgiResponse",
    "AsgiRunner",
    "AsgiScope",
    "AsgiSend",
    "AsgiStreamChannel",
    "AsgiWebSocketRegistry",
    "AsgiWebSocketRequest",
    "AsgiWebSocketTarget",
    "ChunkCallback",
    "HeaderFilter",
    "PathSendResponse",
    "SseEvent",
    "SseResponse",
    "TrailerResponse",
    "WebSocketDisconnect",
    "WebSocketHandshakeResult",
    "WebSocketHttpResponse",
    "WebSocketSession",
    "ZeroCopySendResponse",
    "compile_guard_pattern",
    "extract_last_event_id",
    "is_static_route",
    "run_asgi_websocket",
)

__lazy_modules__ = [
    "vertebra.server.protocols.asgi._sse",
    "vertebra.server.protocols.asgi._websocket",
    "vertebra.server.protocols.asgi._wire",
    "vertebra.server.protocols.asgi.queues",
    "vertebra.server.protocols.asgi.runner",
    "vertebra.server.protocols.asgi.ws_bridge",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DEFAULT_SSE_HEADERS": ("vertebra.server.protocols.asgi._sse", "DEFAULT_SSE_HEADERS"),
    "FLAG_FINAL": ("vertebra.server.protocols.asgi.runner", "FLAG_FINAL"),
    "FLAG_STREAMING": ("vertebra.server.protocols.asgi.runner", "FLAG_STREAMING"),
    "FLAG_TRAILERS": ("vertebra.server.protocols.asgi.runner", "FLAG_TRAILERS"),
    "AsgiLifespan": ("vertebra.server.protocols.asgi.runner", "AsgiLifespan"),
    "AsgiProtocolError": ("vertebra.server.protocols.asgi.queues", "AsgiProtocolError"),
    "AsgiReceive": ("vertebra.server.protocols.asgi.queues", "AsgiReceive"),
    "AsgiResponse": ("vertebra.server.protocols.asgi.queues", "AsgiResponse"),
    "AsgiRunner": ("vertebra.server.protocols.asgi.runner", "AsgiRunner"),
    "AsgiScope": ("vertebra._vertebra", "AsgiScope"),
    "AsgiSend": ("vertebra.server.protocols.asgi.queues", "AsgiSend"),
    "AsgiStreamChannel": ("vertebra._vertebra", "AsgiStreamChannel"),
    "AsgiWebSocketRegistry": ("vertebra.server.protocols.asgi.ws_bridge", "AsgiWebSocketRegistry"),
    "AsgiWebSocketRequest": ("vertebra.server.protocols.asgi.ws_bridge", "AsgiWebSocketRequest"),
    "AsgiWebSocketTarget": ("vertebra.server.protocols.asgi.ws_bridge", "AsgiWebSocketTarget"),
    "ChunkCallback": ("vertebra.server.protocols.asgi.queues", "ChunkCallback"),
    "HeaderFilter": ("vertebra.server.protocols.asgi._wire", "HeaderFilter"),
    "PathSendResponse": ("vertebra.server.protocols.asgi._wire", "PathSendResponse"),
    "SseEvent": ("vertebra.server.protocols.asgi._sse", "SseEvent"),
    "SseResponse": ("vertebra.server.protocols.asgi._sse", "SseResponse"),
    "TrailerResponse": ("vertebra.server.protocols.asgi._wire", "TrailerResponse"),
    "WebSocketDisconnect": ("vertebra.server.protocols.asgi._websocket", "WebSocketDisconnect"),
    "WebSocketHandshakeResult": ("vertebra.server.protocols.asgi._websocket", "WebSocketHandshakeResult"),
    "WebSocketHttpResponse": ("vertebra.server.protocols.asgi._wire", "WebSocketHttpResponse"),
    "WebSocketSession": ("vertebra.server.protocols.asgi._websocket", "WebSocketSession"),
    "ZeroCopySendResponse": ("vertebra.server.protocols.asgi._wire", "ZeroCopySendResponse"),
    "compile_guard_pattern": ("vertebra.server.protocols.asgi._wire", "compile_guard_pattern"),
    "extract_last_event_id": ("vertebra.server.protocols.asgi._sse", "extract_last_event_id"),
    "is_static_route": ("vertebra.server.protocols.asgi._wire", "is_static_route"),
    "run_asgi_websocket": ("vertebra.server.protocols.asgi._websocket", "run_asgi_websocket"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
