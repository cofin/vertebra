"""Vertebra RSGI v1.6 adapter, WebSocket protocol, and protocol detection helpers."""

from vertebra.server.protocols.detect import InterfaceMode, detect_interface, is_rsgi_app
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.rsgi.websocket import RsgiWebSocketApp

__all__ = (
    "InterfaceMode",
    "RsgiAdapter",
    "RsgiWebSocketApp",
    "detect_interface",
    "is_rsgi_app",
)
