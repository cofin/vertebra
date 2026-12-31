"""Vertebra RSGI 2.0 adapter, WebSocket protocol, exceptions, and protocol detection helpers."""

from vertebra._vertebra import RSGIProtocolClosed, RSGIProtocolError, RSGIReadError
from vertebra.server.protocols.detect import InterfaceMode, detect_interface, is_rsgi_app
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.rsgi.websocket import (
    RsgiWebSocketApp,
    RsgiWebSocketMessage,
    RsgiWebSocketMessageType,
    RsgiWebSocketProtocol,
    RsgiWebSocketReader,
    RsgiWebSocketWriter,
)

__all__ = (
    "InterfaceMode",
    "RSGIProtocolClosed",
    "RSGIProtocolError",
    "RSGIReadError",
    "RsgiAdapter",
    "RsgiWebSocketApp",
    "RsgiWebSocketMessage",
    "RsgiWebSocketMessageType",
    "RsgiWebSocketProtocol",
    "RsgiWebSocketReader",
    "RsgiWebSocketWriter",
    "detect_interface",
    "is_rsgi_app",
)
